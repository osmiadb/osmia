package node

import (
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
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const defectConsumerColdStartIgnoresInflight = "consumer_cold_start_ignores_inflight"

// The Consumers of the node. Each Data Shard decides the deliveries and the
// settlements of its events in its Adjudicator, which keeps the state of
// each Consumer in the keys of the kind consumer_state and decides every
// change of it before the entry. The node gives the Adjudicator the
// Consumers of the catalog of the shard (consumerSet), sends it the
// requests of the deliveries for the workers of the Consumers
// (subscription), sends it the settlements (Settle), and runs the changes of
// the Consumers over time in the pass of the transitions.
//
// A worker attaches to a Consumer with Subscribe, and asks for events with
// credits. The node delivers the events of all the shards of the Consumer to
// the workers that have credits, in turn. A shard is asked for a delivery
// only while it can have events to deliver: after a worker attached, after
// the Adjudicator of the shard said that the Consumer can deliver more, and
// after the pass of the transitions found a redelivery due. So a credit of
// one never waits on a shard with nothing to deliver. A worker that
// detaches leaves its deliveries in progress: they wait for their ack_wait,
// and come again after it.
//
// Each Consumer with workers has a dispatcher: a task of the executor of
// the node, which the attach of its first worker registers. Each step asks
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
	consumers   map[uint64]adjudicator.Consumer
	tenantTypes map[catalog.ObjectID]string
}

// setStream is a Stream of a consumerSet: its retention, its Consumers in
// increasing order of their IDs, and the tree of their filters. The Stream
// of a Queue has the Queue as its one Consumer, which takes every event.
type setStream struct {
	workQueue bool
	queue     bool
	ids       []uint64
	topics    topicTree
}

var _ adjudicator.ConsumerSet = (*consumerSet)(nil)

func (s *consumerSet) Catalog() logentry.LSN { return s.catalog }

func (s *consumerSet) Stream(id logentry.StreamID) (bool, []uint64, bool) {
	st, ok := s.streams[id]
	if !ok {
		return false, nil, false
	}
	return st.workQueue, st.ids, true
}

func (s *consumerSet) Consumer(id uint64) (adjudicator.Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}

func (s *consumerSet) Match(stream logentry.StreamID, typ string) []uint64 {
	st, ok := s.streams[stream]
	if !ok {
		return nil
	}
	if st.queue {
		return st.ids
	}
	return st.topics.match(typ)
}

// topicTree finds the filters that match a TYPE. A node of the tree is a
// word of a TYPE, and a filter hangs at the node of its first segments that
// are words, before its first '*' or '#'. The filters that can match a
// TYPE hang on the path of its first segments, so match visits that path
// alone, and checks each filter there with catalog.MatchTopic, the one rule
// of the matching.
type topicTree struct {
	filters []topicFilter
	next    map[string]*topicTree
}

type topicFilter struct {
	id     uint64
	filter string
}

func (t *topicTree) add(id uint64, filter string) {
	node := t
	for _, seg := range strings.Split(filter, ".") {
		if seg == "*" || seg == "#" {
			break
		}
		if node.next == nil {
			node.next = map[string]*topicTree{}
		}
		child, ok := node.next[seg]
		if !ok {
			child = &topicTree{}
			node.next[seg] = child
		}
		node = child
	}
	node.filters = append(node.filters, topicFilter{id: id, filter: filter})
}

// match returns the IDs of the filters that match typ, in increasing order.
func (t *topicTree) match(typ string) []uint64 {
	var out []uint64
	node := t
	segs := strings.Split(typ, ".")
	for i := 0; node != nil; i++ {
		for _, f := range node.filters {
			if catalog.MatchTopic(f.filter, typ) {
				out = append(out, f.id)
			}
		}
		if i == len(segs) {
			break
		}
		node = node.next[segs[i]]
	}
	slices.Sort(out)
	return out
}

// buildConsumerSet returns the Consumers of the catalog of the state v.
func buildConsumerSet(v *statemachine.View) (*consumerSet, error) {
	defs, err := listStreams(v)
	if err != nil {
		return nil, err
	}
	get := catalog.Get(v.Get)
	tenantTypes, err := catalog.Scan(v.Scan).TenantTypeNames()
	if err != nil {
		return nil, err
	}
	set := &consumerSet{catalog: v.CatalogVersion(), streams: map[logentry.StreamID]*setStream{}, consumers: map[uint64]adjudicator.Consumer{}, tenantTypes: tenantTypes}
	for _, d := range defs {
		st := &setStream{workQueue: d.def.Retention == catalog.RetentionWorkQueue}
		for _, a := range d.def.Consumers {
			desc, found, err := get.Descriptor(a.ID)
			if err != nil {
				return nil, err
			}
			c, ok := desc.(*catalog.Consumer)
			if !found || !ok {
				return nil, fmt.Errorf("the stream %d has the consumer %d, which has no definition of a consumer", d.def.ID, a.ID)
			}
			set.consumers[uint64(a.ID)] = adjudicatorConsumer(c)
			st.ids = append(st.ids, uint64(a.ID))
			st.topics.add(uint64(a.ID), a.Filter)
		}
		set.streams[logentry.StreamID(d.def.ID)] = st
	}
	queues, err := listQueues(v)
	if err != nil {
		return nil, err
	}
	for _, q := range queues {
		id := uint64(q.def.ID)
		set.consumers[id] = adjudicatorQueue(q.def, q.schema+"."+q.name)
		set.streams[logentry.StreamID(id)] = &setStream{queue: true, ids: []uint64{id}}
	}
	return set, nil
}

// adjudicatorQueue returns the Queue q, whose name with its namespace is
// name, as the Adjudicator decides its deliveries: the one Consumer of its
// Stream, with the ID of the Queue, which takes every event of the Stream
// and holds the size limits of the Queue.
func adjudicatorQueue(q *catalog.Queue, name string) adjudicator.Consumer {
	return adjudicator.Consumer{
		ID: uint64(q.ID), Stream: logentry.StreamID(q.ID), Start: adjudicator.ConsumerStartLatest, IsQueue: true, Name: name,
		Limits: commitrequest.StreamLimits{
			HasMaxSize: q.HasMaxSize, MaxSize: q.MaxSizeBytes, HasMaxSizePerTenant: q.HasMaxSizePerTenant, MaxSizePerTenant: q.MaxSizePerTenantBytes, IsQueue: true,
		},
		MaxInflightPerTenant: q.MaxInflightPerTenant, MaxInflight: q.MaxInflight, AckWaitMicros: q.AckWaitMicros, MaxDeliver: q.MaxDeliver, MaxDefer: q.MaxDefer,
		RetryDelayMinMicros: q.RetryDelayMinMicros, RetryDelayMaxMicros: q.RetryDelayMaxMicros,
		HasDeadLetterMaxAge: q.HasDeadLetterMaxAge, DeadLetterMaxAge: q.DeadLetterMaxAge,
		HasDeadLetterMaxSize: q.HasDeadLetterMaxSize, DeadLetterMaxSize: q.DeadLetterMaxSize,
	}
}

// adjudicatorConsumer returns the Consumer c as the Adjudicator decides its
// deliveries.
func adjudicatorConsumer(c *catalog.Consumer) adjudicator.Consumer {
	out := adjudicator.Consumer{
		ID: uint64(c.ID), Stream: logentry.StreamID(c.Stream), StartAtMicros: c.StartAtMicros,
		MaxInflightPerTenant: c.MaxInflightPerTenant, MaxInflight: c.MaxInflight, AckWaitMicros: c.AckWaitMicros, MaxDeliver: c.MaxDeliver, MaxDefer: c.MaxDefer,
		RetryDelayMinMicros: c.RetryDelayMinMicros, RetryDelayMaxMicros: c.RetryDelayMaxMicros,
		HasDeadLetterMaxAge: c.HasDeadLetterMaxAge, DeadLetterMaxAge: c.DeadLetterMaxAge,
		HasDeadLetterMaxSize: c.HasDeadLetterMaxSize, DeadLetterMaxSize: c.DeadLetterMaxSize,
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
// built once for each catalog version.
type shardConsumers struct {
	mu   sync.Mutex
	last *consumerSet
}

// at returns the consumerSet of the catalog of the state v.
func (c *shardConsumers) at(v *statemachine.View) (*consumerSet, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last != nil && c.last.catalog == v.CatalogVersion() {
		return c.last, nil
	}
	set, err := buildConsumerSet(v)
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
	n    *Node
	mu   sync.Mutex
	subs map[uint64]*subscription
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
	return &consumerEngine{n: n, subs: map[uint64]*subscription{}, live: map[*subscription]bool{}, ctx: ctx, cancel: cancel}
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

// detachAll detaches each worker with closeErr, and closes the dispatchers
// of their subscriptions. A worker that attaches later gets a new
// subscription.
func (e *consumerEngine) detachAll(closeErr error) error {
	e.mu.Lock()
	subs := make([]*subscription, 0, len(e.subs))
	for _, id := range slices.Sorted(maps.Keys(e.subs)) {
		subs = append(subs, e.subs[id])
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
func (e *consumerEngine) detachMissing(exists func(id uint64) (bool, error)) ([]*subscription, error) {
	e.mu.Lock()
	ids := slices.Sorted(maps.Keys(e.subs))
	e.mu.Unlock()
	var gone []*subscription
	for _, id := range ids {
		ok, err := exists(id)
		if err != nil {
			return gone, err
		}
		e.mu.Lock()
		sub := e.subs[id]
		e.mu.Unlock()
		if !ok && sub != nil {
			sub.detach(catalog.NotFound(catalog.ObjectConsumer, sub.name))
			gone = append(gone, sub)
		}
	}
	return gone, nil
}

// closeDispatchers closes the dispatchers of subs, which left the engine.
func closeDispatchers(subs []*subscription) error {
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.closeDispatcher())
	}
	return err
}

// subscription is a Consumer with workers. Its dispatcher asks the shards
// for deliveries while the workers have credits.
type subscription struct {
	e      *consumerEngine
	id     uint64
	stream logentry.StreamID
	name   string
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
	if e.subs[sub.id] == sub {
		delete(e.subs, sub.id)
	}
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
	Type      string
	// HasTenant is true for an event of a tenant: of the tenant type
	// TenantTypeID, whose name with its namespace is TenantType, and the
	// tenant ID Tenant. TenantType is empty when the catalog no longer has
	// the tenant type.
	HasTenant    bool
	TenantTypeID uint64
	TenantType   string
	Tenant       string
	DeliverCount uint64
	RedriveCount uint64
	Headers      []logentry.StreamHeader
	Payload      []byte
	// OrderingKey is the ordering key of the event, or empty when it has
	// none.
	OrderingKey string
	AckWait     time.Duration
}

// Subscribe attaches a worker to the Consumer name: a name with its
// namespace, or a name in the namespace public. Every Data Shard first
// catches up with the catalog of Meta, and at least with the catalog
// version minCatalog. It fails with OBJECT_NOT_FOUND when the Consumer does
// not exist, and with LEADER_UNAVAILABLE when the node does not lead every
// shard.
func (n *Node) Subscribe(ctx context.Context, name string, minCatalog logentry.LSN) (*Worker, error) {
	if n.leader == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	ids := make([]string, len(n.dataShards))
	for i, sh := range n.dataShards {
		ids[i] = sh.id
	}
	if err := n.router.CatchUpCatalog(ctx, minCatalog, ids...); err != nil {
		return nil, err
	}
	id, stream, qualifiedName, metaVer, err := n.consumerNamed(name)
	if err != nil {
		return nil, err
	}
	w := n.consumers.attach(uint64(id), logentry.StreamID(stream), qualifiedName)
	// A term that ended before the attach did not detach the worker.
	for _, sh := range n.shards {
		if _, err := sh.leading(); err != nil {
			w.Close()
			return nil, err
		}
	}
	if n.meta.catalogVersion() > metaVer {
		exists, err := n.consumerExists(id)
		if err != nil {
			w.Close()
			return nil, err
		}
		if !exists {
			w.Close()
			return nil, catalog.NotFound(catalog.ObjectConsumer, qualifiedName)
		}
	}
	return w, nil
}

// consumerExists reports whether the descriptor id of a Consumer or a Queue
// exists in Meta.
func (n *Node) consumerExists(id catalog.ObjectID) (bool, error) {
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	defer func() { _ = v.Close() }()
	return consumerIn(v, id)
}

// consumerIn reports whether the descriptor id of a Consumer or a Queue
// exists in the catalog of the state v of Meta.
func consumerIn(v *statemachine.View, id catalog.ObjectID) (bool, error) {
	d, found, err := catalog.Get(v.Get).Descriptor(id)
	if err != nil || !found {
		return false, err
	}
	switch d.(type) {
	case *catalog.Consumer, *catalog.Queue:
		return true, nil
	}
	return false, nil
}

// consumerNamed returns the object ID of the Consumer or the Queue name in
// the catalog of Meta, the object ID of its Stream, which is the Queue for a
// Queue, its qualified name, and Meta's catalog version at the read.
func (n *Node) consumerNamed(name string) (id, stream catalog.ObjectID, qualified string, version logentry.LSN, err error) {
	schema, object, ok := strings.Cut(name, ".")
	if !ok {
		schema, object = catalog.PublicName, name
	}
	qualified = schema + "." + object
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return 0, 0, "", 0, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	defer func() { _ = v.Close() }()
	get := catalog.Get(v.Get)
	notFound := catalog.NotFound(catalog.ObjectConsumer, qualified)
	ns, found, err := get.Name(catalog.NoNamespace, schema)
	if err != nil {
		return 0, 0, "", 0, err
	}
	if !found || ns.Kind != catalog.KindNamespace {
		return 0, 0, "", 0, notFound
	}
	target, found, err := get.Name(ns.ID, object)
	if err != nil {
		return 0, 0, "", 0, err
	}
	if !found || (target.Kind != catalog.KindConsumer && target.Kind != catalog.KindQueue) {
		return 0, 0, "", 0, notFound
	}
	d, found, err := get.Descriptor(target.ID)
	if err != nil {
		return 0, 0, "", 0, err
	}
	switch d := d.(type) {
	case *catalog.Consumer:
		if found {
			return d.ID, d.Stream, qualified, v.CatalogVersion(), nil
		}
	case *catalog.Queue:
		if found {
			return d.ID, d.ID, qualified, v.CatalogVersion(), nil
		}
	}
	return 0, 0, "", 0, fmt.Errorf("the name of the consumer or queue %d names no definition of one", target.ID)
}

// attach adds a worker to the subscription of the Consumer id of the Stream
// stream, and registers its dispatcher when it has none. Every shard can
// then have events to deliver. After the engine stopped, the worker is
// detached.
func (e *consumerEngine) attach(id uint64, stream logentry.StreamID, name string) *Worker {
	e.mu.Lock()
	defer e.mu.Unlock()
	sub, ok := e.subs[id]
	if !ok {
		sub = &subscription{e: e, id: id, stream: stream, name: name, ready: map[*shardUnit]bool{}, signals: map[*shardUnit]uint64{}}
		if e.ctx.Err() != nil {
			return &Worker{sub: sub, closed: true, signal: make(chan struct{}, 1)}
		}
		sub.task = e.n.o.Executor.Register("dispatcher of the consumer "+name, background.Autonomous, sub.step, sub.failed)
		e.subs[id] = sub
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

// drop removes the subscription of a dropped Consumer id, and fails all
// attached workers at once with OBJECT_NOT_FOUND, so that the workers that
// wait wake, and closes its dispatcher. A step of the dispatcher in flight
// ends its waits with the end of its context.
func (e *consumerEngine) drop(id uint64) error {
	e.mu.Lock()
	sub, ok := e.subs[id]
	e.mu.Unlock()
	if !ok {
		return nil
	}
	return sub.end(catalog.NotFound(catalog.ObjectConsumer, sub.name))
}

// ready records that the Consumers ids can have events to deliver on sh.
func (e *consumerEngine) ready(sh *shardUnit, ids []uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range ids {
		if sub, ok := e.subs[id]; ok {
			sub.ready[sh] = true
			sub.signals[sh]++
			sub.wake()
		}
	}
}

// AddCredits adds n credits to w. It fails with INVALID_REQUEST when the
// credits of w would pass the largest uint64.
func (w *Worker) AddCredits(n uint64) error {
	e := w.sub.e
	e.mu.Lock()
	defer e.mu.Unlock()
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
	if len(sub.workers) > 0 || e.subs[sub.id] != sub {
		return false
	}
	delete(e.subs, sub.id)
	return true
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

// pickShard returns the next shard that can have events to deliver, in turn,
// or nil. The caller holds the mutex of the engine.
func (sub *subscription) pickShard() *shardUnit {
	shards := sub.e.n.dataShards
	for i := range shards {
		sh := shards[(sub.next+i)%len(shards)]
		if sub.ready[sh] {
			sub.next = (sub.next + i + 1) % len(shards)
			return sh
		}
	}
	return nil
}

// readyShards returns the number of the shards that can have events to
// deliver, at least 1. The caller holds the mutex of the engine.
func (sub *subscription) readyShards() uint64 {
	n := uint64(0)
	for _, ready := range sub.ready {
		if ready {
			n++
		}
	}
	return max(n, 1)
}

// step is the step of the dispatcher of sub. It asks the next shard that
// can have events to deliver for deliveries, while the workers of sub have
// credits, and gives them the events.
func (sub *subscription) step(ctx context.Context) (background.Next, error) {
	e := sub.e
	e.mu.Lock()
	var sh *shardUnit
	if credits := sub.credits(); credits > 0 {
		sh = sub.pickShard()
	}
	if sh == nil {
		e.mu.Unlock()
		return background.Next{}, nil
	}
	limit := int(min(max(sub.credits()/sub.readyShards(), 1), maxDeliverBatch))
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
	ans, err := sub.e.n.consumerCommit(ctx, sh, commitrequest.ConsumerDeliver{Stream: sub.stream, Consumer: sub.id, Max: limit})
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
		typeName := set.tenantTypes[catalog.ObjectID(d.TenantTypeID)]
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
		out = append(out, Delivered{
			Receipt: d.Receipt, EventID: d.EventID, Seq: d.Seq, EmittedAt: time.UnixMicro(d.EmittedAt).UTC(), Type: d.Type,
			HasTenant: d.HasTenant, TenantTypeID: d.TenantTypeID, TenantType: typeName, Tenant: d.Tenant, DeliverCount: d.DeliverCount, RedriveCount: d.RedriveCount,
			Headers: ev.Headers, Payload: ev.Payload, OrderingKey: d.OrderingKey, AckWait: time.Duration(d.AckWaitMicros) * time.Microsecond,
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
	if err := n.router.CatchUpCatalog(ctx, 0, sh.id); err != nil {
		return commitrequest.Answer{}, err
	}
	adj, err := sh.leading()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	for {
		ans, err := adj.Commit(ctx, commitrequest.Request{
			Snapshot:  sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{op},
			Catalog:   sh.catalogVersion(),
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
		case commitrequest.BuildAgain:
			if err := waitShardCatalogApplied(ctx, sh); err != nil {
				return commitrequest.Answer{}, err
			}
		case commitrequest.Unknown:
			return commitrequest.Answer{}, ans.Err
		case commitrequest.Aborted:
			// The request reads nothing, so no entry conflicts with it.
			return commitrequest.Answer{}, fmt.Errorf("a request of a consumer on shard %q aborted, and it reads nothing", sh.id)
		}
	}
}

// SettleKind is the action of a SettleAction.
type SettleKind uint8

// The actions of Settle.
const (
	SettleAck SettleKind = iota + 1
	SettleNak
	SettleTerm
	SettleExtend
	SettleCancel
)

// SettleAction is one action of Settle.
type SettleAction struct {
	Receipt string
	Kind    SettleKind
	// HasDelay and Delay are the delay of a NAK, and HasReason and Reason
	// the reason of a NAK or a TERM.
	HasDelay  bool
	Delay     time.Duration
	HasReason bool
	Reason    string
}

// Settle applies the actions, each in its own entry, and returns the error of
// each, or nil when it took effect. It groups the actions by the shard of
// their receipts, and runs the shards at the same time, each in the order of
// the actions. An action on a shard that stops gets LEADER_UNAVAILABLE, and
// the actions of the other shards keep their results.
func (n *Node) Settle(ctx context.Context, actions []SettleAction) []error {
	out := make([]error, len(actions))
	byShard := map[*shardUnit][]int{}
	var order []*shardUnit
	for i, a := range actions {
		r, ok := settleReceipt(a.Receipt)
		if !ok {
			out[i] = adjudicatorReceiptInvalid()
			continue
		}
		sh, err := n.receiptShard(r)
		if err != nil {
			out[i] = err
			continue
		}
		if _, ok := byShard[sh]; !ok {
			order = append(order, sh)
		}
		byShard[sh] = append(byShard[sh], i)
	}
	background.ForkJoin(len(order), func(j int) {
		sh := order[j]
		for _, i := range byShard[sh] {
			out[i] = n.settleOne(ctx, sh, actions[i])
		}
	})
	return out
}

// settleReceipt reads the receipt s of an action of Settle. ok is false when
// s is no receipt of an event that the DB could have issued: it does not
// decode, it names the object 0, or its tenant ID breaks the rule of tenant
// IDs. A receipt of the DB has the right checksum, so a receipt that a
// client built can pass the decode with such parts, and the action fails
// alone on them.
func settleReceipt(s string) (r keyspace.Receipt, ok bool) {
	r, err := keyspace.DecodeReceipt(s)
	if err != nil || r.ObjectID == 0 {
		return keyspace.Receipt{}, false
	}
	if id, has := r.Tenant.ID(); has {
		if _, err := tenant.Parse(r.Tenant.TypeID(), id, "the tenant of the receipt"); err != nil {
			return keyspace.Receipt{}, false
		}
	}
	if _, err := keyspace.EncodeStreamTenantPart(r.Tenant); err != nil {
		return keyspace.Receipt{}, false
	}
	return r, true
}

// adjudicatorReceiptInvalid is the failure of an action whose receipt names
// no event that the action can settle.
func adjudicatorReceiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress and no scheduled event that the action can take")
}

// receiptShard returns the Data Shard of the event of the receipt r.
func (n *Node) receiptShard(r keyspace.Receipt) (*shardUnit, error) {
	id, has := r.Tenant.ID()
	if !has {
		return n.global, nil
	}
	sh, err := n.router.ShardForTenant(r.Tenant.TypeID(), id)
	if err != nil {
		return nil, err
	}
	return sh.(nodeShard).unit, nil
}

// settleOne applies the action a on sh.
func (n *Node) settleOne(ctx context.Context, sh *shardUnit, a SettleAction) error {
	r, ok := settleReceipt(a.Receipt)
	if !ok {
		return adjudicatorReceiptInvalid()
	}
	if a.HasReason && len(a.Reason) > commitrequest.MaxReasonBytes {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the reason has %d bytes, more than the limit of %d bytes", len(a.Reason), commitrequest.MaxReasonBytes))
	}
	if a.HasDelay && (a.Delay < 0 || a.Delay > commitrequest.MaxNakDelayMicros*time.Microsecond) {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the delay of the NAK is outside the range from 0 to %s", time.Duration(commitrequest.MaxNakDelayMicros)*time.Microsecond))
	}
	tn, has := r.Tenant.ID()
	var op commitrequest.StreamOp
	switch {
	case r.Kind == keyspace.ReceiptScheduled && a.Kind == SettleCancel:
		op = commitrequest.StreamCancel{Stream: logentry.StreamID(r.ObjectID), HasTenant: has, TenantTypeID: r.Tenant.TypeID(), Tenant: tn, EventID: r.EventID, Token: r.Token}
	case r.Kind == keyspace.ReceiptScheduled && a.Kind == SettleExtend:
		op = commitrequest.StreamExtend{Stream: logentry.StreamID(r.ObjectID), HasTenant: has, TenantTypeID: r.Tenant.TypeID(), Tenant: tn, EventID: r.EventID, Token: r.Token, LatestMicros: latestTimestampMicros}
	case r.Kind == keyspace.ReceiptDelivery && a.Kind != SettleCancel:
		stream, ok, err := n.consumerStream(sh, r.ObjectID)
		if err != nil {
			return err
		}
		if !ok {
			return adjudicatorReceiptInvalid()
		}
		s := commitrequest.ConsumerSettle{
			Stream: stream, Consumer: r.ObjectID, HasTenant: has, TenantTypeID: r.Tenant.TypeID(), Tenant: tn, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
			HasReason: a.HasReason, Reason: a.Reason,
		}
		switch a.Kind {
		case SettleAck:
			s.Action = commitrequest.SettleAck
		case SettleNak:
			s.Action, s.HasDelay, s.DelayMicros = commitrequest.SettleNak, a.HasDelay, a.Delay.Microseconds()
		case SettleTerm:
			s.Action = commitrequest.SettleTerm
		case SettleExtend:
			s.Action = commitrequest.SettleExtend
		case SettleCancel:
		}
		op = s
	default:
		return adjudicatorReceiptInvalid()
	}
	_, err := n.consumerCommit(ctx, sh, op)
	return err
}

// latestTimestampMicros is the last instant of TIMESTAMP, in microseconds
// since the Unix epoch: 9999-12-31 23:59:59.999999 UTC.
const latestTimestampMicros = 253402300799999999

// consumerStream returns the Stream of the Consumer id in the catalog of sh.
// ok is false when the catalog has no such Consumer.
func (n *Node) consumerStream(sh *shardUnit, id uint64) (logentry.StreamID, bool, error) {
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
// The step reads ConsumerState once for each Consumer that it checks. It
// takes its decision from that read, and records with pend the next
// deadline of a delivery that the read found, the time at which the next
// waiting event becomes due, and the time at which the oldest event of a
// DLQ passes its dead_letter_max_age, also in a step that runs a request. The Adjudicator moves a deadline out of
// the next ones at the first read after it passed, so a later read finds it
// due, but not next. From the read that found it pending, a deadline that
// passes later in the pass stays the next transition of the shard, and the
// pass is due at it.
func (n *Node) consumerTransition(ctx context.Context, sh *shardUnit, v *statemachine.View, now int64) (bool, error) {
	p := &n.transitions
	set, err := sh.consumers.at(v)
	if err != nil {
		return false, err
	}
	for _, id := range slices.Sorted(maps.Keys(set.consumers)) {
		c := set.consumers[id]
		workQueue, _, _ := set.Stream(c.Stream)
		meta, found, err := consumerMeta(v, id)
		if err != nil {
			return false, err
		}
		_, _, seeking, err := firstKey(v, keyspace.ConsumerSeekSpan(id))
		if err != nil {
			return false, err
		}
		if w := (passWork{backfillWork, id}); !p.finished(w) && (seeking || ((workQueue || c.Start != adjudicator.ConsumerStartLatest) && (!found || !meta.BackfillDone))) {
			return true, n.consumerOp(ctx, sh, commitrequest.ConsumerBackfill{Stream: c.Stream, Consumer: id}, w)
		}
		if !found {
			continue
		}
		adj, err := sh.leading()
		if err != nil {
			return false, err
		}
		st, err := adj.ConsumerState(ctx, id)
		if err != nil {
			return false, err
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
			n.consumers.ready(sh, []uint64{id})
		case waiting:
			p.pend(waitAt)
		}
		coldInflight := !st.Loaded && meta.ShardDeliveringCount > 0 && (!testport.Enabled || !testport.Defect(defectConsumerColdStartIgnoresInflight))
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
	if ans.HasNextDue {
		n.transitions.pend(ans.NextDue)
	}
	if ans.More {
		return nil
	}
	n.transitions.finish(w)
	if w.kind == consumerExpireWork {
		n.consumers.ready(sh, []uint64{w.id})
	}
	return nil
}

// consumerMeta reads the state of the Consumer id on the shard of v.
func consumerMeta(v *statemachine.View, id uint64) (keyspace.ConsumerShardMeta, bool, error) {
	raw, found, err := v.Get(keyspace.ConsumerShardMetaKey(id))
	if err != nil || !found {
		return keyspace.ConsumerShardMeta{}, false, err
	}
	m, err := keyspace.DecodeConsumerShardMeta(raw)
	return m, err == nil, err
}

// waitDue returns the earliest time at which an event of the Consumer id on
// the shard of v that waits for a redelivery or is deferred is due, and
// whether it has such an event. At that time, the Consumer can deliver
// again.
func waitDue(v *statemachine.View, id uint64) (at int64, found bool, err error) {
	key, _, found, err := firstKey(v, keyspace.ConsumerWaitDueSpan(id))
	if err != nil || !found {
		return 0, false, err
	}
	_, at, _, err = keyspace.DecodeConsumerWaitDueKey(key)
	return at, err == nil, err
}

// dlqDue returns when the oldest event of the DLQ of c on the shard of v
// passes its dead_letter_max_age, and whether a limit of the DLQ has events
// to delete at the leader time now.
func dlqDue(v *statemachine.View, c adjudicator.Consumer, meta keyspace.ConsumerShardMeta, now int64) (at int64, due bool, err error) {
	if meta.ShardDLQCount == 0 {
		return 0, false, nil
	}
	if used := meta.ShardDLQBytes + meta.ShardOutOfStreamBytes; c.HasDeadLetterMaxSize && (used > c.DeadLetterMaxSize || used < meta.ShardDLQBytes) {
		due = true
	}
	if !c.HasDeadLetterMaxAge {
		return 0, due, nil
	}
	key, _, found, err := firstKey(v, keyspace.ConsumerDLQAgeSpan(c.ID))
	if err != nil || !found {
		return 0, due, err
	}
	_, oldest, _, err := keyspace.DecodeConsumerDLQAgeKey(key)
	if err != nil {
		return 0, false, err
	}
	if oldest > math.MaxInt64-c.DeadLetterMaxAge {
		return 0, due, nil
	}
	at = oldest + c.DeadLetterMaxAge
	return at, due || at <= now, nil
}

// consumersReady returns the callback with which the Adjudicator of sh says
// which Consumers can deliver more.
func (n *Node) consumersReady(sh *shardUnit) func([]uint64) {
	return func(ids []uint64) { n.consumers.ready(sh, ids) }
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
