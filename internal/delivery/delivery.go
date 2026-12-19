package delivery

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

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// LSN is the position of an entry in the log of a shard.
type LSN = logentry.LSN

// TickManual is the trigger of a tick that TRIGGER SCHEDULE emits.
const TickManual = logentry.TickManual

// maxDeliverBatch is the most events of one request of the deliveries.
const maxDeliverBatch = 256

// latestTimestampMicros is the last instant of TIMESTAMP, in microseconds
// since the Unix epoch: 9999-12-31 23:59:59.999999 UTC.
const latestTimestampMicros ids.EpochMicros = 253402300799999999

// MetaView is a read-only view of the Meta Shard catalog.
type MetaView interface {
	Get(key []byte) ([]byte, bool, error)
	CatalogVersion() logentry.LSN
	Close() error
}

// ShardView is a read-only view of a Data Shard used when decoding delivered
// events.
type ShardView interface {
	// StreamEvent returns the raw encoded event at pos of stream, or
	// opt.None when the event no longer exists.
	StreamEvent(stream logentry.StreamID, pos uint64) (opt.Val[[]byte], error)
	// TenantTypeName returns the qualified name of the tenant type id, and
	// whether the catalog still has it.
	TenantTypeName(id ids.TenantTypeID) (string, bool)
	// StreamColumns returns the columns of stream at the view's catalog
	// version, and whether the stream is present.
	StreamColumns(id logentry.StreamID) ([]catalog.Column, bool)
	Close() error
}

// ShardAccess supplies the shard, catalog, fence, and commit operations that
// Service needs without depending on storage, adjudicator, or node packages.
type ShardAccess interface {
	// Ready reports whether the node leads and serves Subscribe and Extend.
	Ready() bool
	// MetaShard returns the ID of the Meta Shard.
	MetaShard() ids.ShardID
	// GlobalShard returns the ID of the Global Shard.
	GlobalShard() ids.ShardID
	// DataShards returns the IDs of all Data Shards.
	DataShards() []ids.ShardID
	// CatchUpCatalog catches up the catalog of Meta and shardIDs to at least
	// minCatalog.
	CatchUpCatalog(ctx context.Context, minCatalog logentry.LSN, shardIDs ...ids.ShardID) error
	// ShardForTenant returns the Data Shard ID that owns the tenant.
	ShardForTenant(typeID ids.TenantTypeID, tenantID string) (ids.ShardID, error)
	// Leading verifies that this node currently leads shardID.
	Leading(shardID ids.ShardID) error
	// MetaCatalogVersion returns the latest applied catalog version on Meta.
	MetaCatalogVersion() logentry.LSN
	// OpenMetaView opens a read-only view of Meta.
	OpenMetaView() (MetaView, error)
	// OpenShardView opens a read-only view of shardID.
	OpenShardView(shardID ids.ShardID) (ShardView, error)
	// ConsumerStream returns the Stream ID of the Consumer id on shardID, or
	// opt.None when the catalog has no such Consumer.
	ConsumerStream(shardID ids.ShardID, id ids.ObjectID) (opt.Val[logentry.StreamID], error)
	// WaitApplied waits until shardID has applied at least lsn.
	WaitApplied(ctx context.Context, shardID ids.ShardID, lsn logentry.LSN) error
	// Commit commits one Consumer stream operation on shardID. When tn has a
	// tenant, the commit enforces the tenant's fence precondition.
	Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant) (commitrequest.Answer, error)
	// LookupTenantFence returns the fence ID of the tenant when it is fenced,
	// or opt.None when it is not.
	LookupTenantFence(typeID ids.TenantTypeID, tenantID string) (opt.Val[[16]byte], error)
	// TenantFenced returns the TENANT_FENCED error for tn and fenceID.
	TenantFenced(tn tenant.Key, fenceID [16]byte) error
}

// Config configures a Service.
type Config struct {
	Shards        ShardAccess
	Executor      *background.Executor
	StopOnFailure func(error)
}

// Service holds the subscriptions of the Consumers, Queues, and Schedules of
// a node and serves Subscribe and Extend.
type Service struct {
	shards        ShardAccess
	executor      *background.Executor
	stopOnFailure func(error)

	mu sync.Mutex
	// subs holds the subscriptions of each Consumer with workers, by the
	// tenant of their workers: the zero Key for the workers of every
	// tenant. A Consumer with no subscription has no entry.
	subs map[ids.ObjectID]map[tenant.Key]*subscription
	// live holds the subscriptions whose dispatcher is registered: those of
	// subs, and those that left subs while their dispatcher closes.
	live map[*subscription]bool
	// ctx ends when Stop stops the service.
	ctx    context.Context
	cancel context.CancelFunc
}

// New constructs a Service using cfg.
func New(cfg Config) *Service {
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		shards:        cfg.Shards,
		executor:      cfg.Executor,
		stopOnFailure: cfg.StopOnFailure,
		subs:          map[ids.ObjectID]map[tenant.Key]*subscription{},
		live:          map[*subscription]bool{},
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Subscription is a detached subscription whose dispatcher must be closed by
// CloseDispatchers after the caller releases any lock a dispatcher step may
// wait on.
type Subscription struct {
	sub *subscription
}

// CloseDispatchers closes the dispatchers of subs, which already left the
// service.
func CloseDispatchers(subs []*Subscription) error {
	var err error
	for _, s := range subs {
		err = errors.Join(err, s.sub.closeDispatcher())
	}
	return err
}

// Stop detaches each worker, and closes the dispatchers, also the ones that
// another goroutine closes, so that it returns after each dispatcher
// closed. A subscription that attaches after Stop has no dispatcher, and
// its workers are detached.
func (s *Service) Stop() error {
	s.mu.Lock()
	s.cancel()
	subs := make([]*subscription, 0, len(s.live))
	for sub := range s.live {
		subs = append(subs, sub)
	}
	s.mu.Unlock()
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.end(nil))
	}
	return err
}

// DetachShard detaches with closeErr each worker that reads shardID, and
// closes the dispatchers of their subscriptions: every worker for Meta,
// whose catalog each Consumer reads, and the workers of the subscriptions
// whose events are on shardID for a Data Shard. A worker that attaches
// later gets a new subscription.
func (s *Service) DetachShard(shardID ids.ShardID, closeErr error) error {
	metaID := s.shards.MetaShard()
	s.mu.Lock()
	var candidates []*subscription
	for _, id := range slices.Sorted(maps.Keys(s.subs)) {
		candidates = append(candidates, s.subsOf(id)...)
	}
	s.mu.Unlock()
	var subs []*subscription
	for _, sub := range candidates {
		if shardID == metaID || sub.reads(shardID) {
			subs = append(subs, sub)
		}
	}
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.end(closeErr))
	}
	return err
}

// DetachMissing detaches with OBJECT_NOT_FOUND the workers of each Consumer
// that exists reports missing from the catalog, and removes its
// subscription. It does not wait, and returns the subscriptions, whose
// dispatchers the caller closes with CloseDispatchers.
func (s *Service) DetachMissing(exists func(id ids.ObjectID) (bool, error)) ([]*Subscription, error) {
	s.mu.Lock()
	ids := slices.Sorted(maps.Keys(s.subs))
	s.mu.Unlock()
	var gone []*Subscription
	for _, id := range ids {
		ok, err := exists(id)
		if err != nil {
			return gone, err
		}
		if ok {
			continue
		}
		s.mu.Lock()
		subs := s.subsOf(id)
		s.mu.Unlock()
		for _, sub := range subs {
			sub.detach(catalog.NotFound(catalog.ObjectConsumer, sub.nameIdent))
			gone = append(gone, &Subscription{sub: sub})
		}
	}
	return gone, nil
}

// Drop removes the subscriptions of a dropped Consumer id, fails all
// attached workers at once with OBJECT_NOT_FOUND so that waiting workers
// wake, and closes their dispatchers.
func (s *Service) Drop(id ids.ObjectID) error {
	s.mu.Lock()
	subs := s.subsOf(id)
	s.mu.Unlock()
	var err error
	for _, sub := range subs {
		kind := catalog.KindConsumer
		if sub.schedule {
			kind = catalog.KindSchedule
		}
		err = errors.Join(err, sub.end(catalog.NotFoundKind(kind, sub.nameIdent)))
	}
	return err
}

// Ready records that the Consumers consumers can have events to deliver on
// shardID.
func (s *Service) Ready(shardID ids.ShardID, consumers []ids.ObjectID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range consumers {
		for _, sub := range s.subs[id] {
			sub.ready[shardID] = true
			sub.signals[shardID]++
			sub.wake()
		}
	}
}

// Workers returns the number of workers connected to the Consumer, Queue, or
// Schedule id.
func (s *Service) Workers(id catalog.ObjectID) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var workers uint64
	for _, sub := range s.subs[id] {
		workers += uint64(len(sub.workers))
	}
	return workers
}

// SubscriptionCount returns the number of Consumers with active
// subscriptions.
func (s *Service) SubscriptionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

// ConsumerIn reports whether the descriptor id of a Consumer, a Queue, or a
// Schedule exists in the catalog read by get.
func ConsumerIn(get func([]byte) ([]byte, bool, error), id catalog.ObjectID) (bool, error) {
	d, found, err := catalog.Get(get).Descriptor(id)
	if err != nil || !found {
		return false, err
	}
	switch d.(type) {
	case *catalog.Consumer, *catalog.Queue, *catalog.Schedule:
		return true, nil
	}
	return false, nil
}

// subsOf returns the subscriptions of the Consumer id, the one of every
// tenant first and then those of one tenant, in the order of their tenants.
// The caller holds s.mu.
func (s *Service) subsOf(id ids.ObjectID) []*subscription {
	byTenant := s.subs[id]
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

// remove takes sub from the subscriptions of the service, when it is there.
// The caller holds s.mu.
func (s *Service) remove(sub *subscription) bool {
	byTenant := s.subs[sub.id]
	if byTenant[sub.tenant] != sub {
		return false
	}
	delete(byTenant, sub.tenant)
	if len(byTenant) == 0 {
		delete(s.subs, sub.id)
	}
	return true
}

// attach adds a worker to the subscription of the Consumer id of the Stream
// stream for the tenant tn, or for every tenant with the zero Key, and
// registers its dispatcher when it has none. schedule is true for a
// Schedule, whose ticks are on the Global Shard alone. Every shard of the
// subscription can then have events to deliver. After the service stopped,
// the worker is detached.
func (s *Service) attach(id ids.ObjectID, stream logentry.StreamID, name string, nameIdent dberr.Ident, tn tenant.Key, schedule bool) *Worker {
	dataShards := s.shards.DataShards()
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[id][tn]
	if !ok {
		sub = &subscription{
			s:         s,
			id:        id,
			stream:    stream,
			name:      name,
			nameIdent: nameIdent,
			tenant:    tn,
			schedule:  schedule,
			ready:     map[ids.ShardID]bool{},
			signals:   map[ids.ShardID]uint64{},
		}
		if s.ctx.Err() != nil {
			return &Worker{sub: sub, closed: true, signal: make(chan struct{}, 1)}
		}
		sub.task = s.executor.Register("dispatcher of the consumer "+name, background.Autonomous, sub.step, sub.failed)
		if s.subs[id] == nil {
			s.subs[id] = map[tenant.Key]*subscription{}
		}
		s.subs[id][tn] = sub
		s.live[sub] = true
	}
	w := &Worker{sub: sub, signal: make(chan struct{}, 1)}
	sub.workers = append(sub.workers, w)
	for _, shID := range dataShards {
		sub.ready[shID] = true
		sub.signals[shID]++
	}
	sub.wake()
	return w
}

// subscription is a Consumer with workers, of every tenant or of one. Its
// dispatcher asks the shards for deliveries while the workers have credits.
type subscription struct {
	s         *Service
	id        ids.ObjectID
	stream    logentry.StreamID
	name      string
	nameIdent dberr.Ident
	// tenant is the tenant of the workers, or the zero Key for the workers
	// of every tenant. schedule is true for a Schedule, whose events are on
	// the Global Shard alone.
	tenant   tenant.Key
	schedule bool
	// task is the dispatcher, or nil for a subscription that attached after
	// the service stopped.
	task *background.Task
	// The fields below are under s.mu. ready holds the shards that can have
	// events to deliver, signals counts the signals of each shard, and next
	// is the index of the shard to ask first.
	workers []*Worker
	turn    int
	ready   map[ids.ShardID]bool
	signals map[ids.ShardID]uint64
	next    int
}

func (sub *subscription) wake() {
	if sub.task != nil {
		sub.task.Wake()
	}
}

func (sub *subscription) end(closeErr error) error {
	sub.detach(closeErr)
	return sub.closeDispatcher()
}

func (sub *subscription) detach(closeErr error) {
	s := sub.s
	s.mu.Lock()
	for _, w := range sub.workers {
		w.closed = true
		w.closeErr = closeErr
		if closeErr != nil {
			w.queue = nil
		}
		signal(w.signal)
	}
	sub.workers = nil
	s.remove(sub)
	s.mu.Unlock()
}

func (sub *subscription) closeDispatcher() error {
	if sub.task == nil {
		return nil
	}
	err := sub.task.Close()
	if err != nil && !errors.Is(err, context.Canceled) {
		err = fmt.Errorf("close the background task dispatcher of the consumer %s: %w", sub.name, err)
	} else {
		err = nil
	}
	s := sub.s
	s.mu.Lock()
	delete(s.live, sub)
	s.mu.Unlock()
	return err
}

// Worker is a worker attached to a Consumer: the deliveries for it, and its
// credits. Its methods are safe for concurrent use.
type Worker struct {
	sub *subscription
	// The fields below are under sub.s.mu.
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
func (s *Service) Subscribe(ctx context.Context, name string, tn tenant.Key, minCatalog LSN) (*Worker, error) {
	if !s.shards.Ready() {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog); err != nil {
		return nil, err
	}
	t, err := s.eventTarget(name, catalog.KindConsumer, catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule)
	if err != nil {
		return nil, err
	}
	if _, has := tn.Get(); has {
		if err := t.checkPartition(tn, dberr.Sprintf("SubscribeInit")); err != nil {
			return nil, err
		}
	}
	shards, err := s.eventShards(tn, t.kind == catalog.KindSchedule)
	if err != nil {
		return nil, err
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog, shards...); err != nil {
		return nil, err
	}
	w := s.attach(t.id, t.stream, t.qualified.String(), t.qualified, tn, t.kind == catalog.KindSchedule)
	// A term that ended before the attach did not detach the worker.
	if err := s.shards.Leading(s.shards.MetaShard()); err != nil {
		w.Close()
		return nil, err
	}
	for _, shID := range shards {
		if err := s.shards.Leading(shID); err != nil {
			w.Close()
			return nil, err
		}
	}
	if s.shards.MetaCatalogVersion() > t.version {
		exists, err := s.consumerExists(t.id)
		if err != nil {
			w.Close()
			return nil, err
		}
		if !exists {
			w.Close()
			return nil, catalog.NotFoundKind(catalog.KindConsumer, t.qualified)
		}
	}
	return w, nil
}

// eventShards returns the Data Shards of the events that a worker of the
// tenant tn takes: the Global Shard for a Schedule, and the shards of
// tenantShards otherwise.
func (s *Service) eventShards(tn tenant.Key, schedule bool) ([]ids.ShardID, error) {
	if schedule {
		return []ids.ShardID{s.shards.GlobalShard()}, nil
	}
	if _, has := tn.Get(); !has {
		return s.shards.DataShards(), nil
	}
	shID, err := s.partitionShard(tn)
	if err != nil {
		return nil, err
	}
	return []ids.ShardID{shID}, nil
}

// partitionShard returns the shard of the partition of the tenant tn: the
// shard of the tenant, or the Global Shard for the zero Key.
func (s *Service) partitionShard(tn tenant.Key) (ids.ShardID, error) {
	id, has := tn.Get()
	if !has {
		return s.shards.GlobalShard(), nil
	}
	return s.shards.ShardForTenant(ids.TenantTypeID(tn.TypeID()), id)
}

// consumerExists reports whether the descriptor id of a Consumer, a Queue,
// or a Schedule exists in Meta.
func (s *Service) consumerExists(id catalog.ObjectID) (bool, error) {
	v, err := s.shards.OpenMetaView()
	if err != nil {
		return false, err
	}
	defer func() { _ = v.Close() }()
	return ConsumerIn(v.Get, id)
}

// eventTarget is a Consumer, a Queue, a Stream, or a Schedule that a request
// names, as the catalog of Meta has it.
type eventTarget struct {
	kind catalog.ObjectKind
	// id is the object ID of the target, and stream the object ID of its
	// Stream: the Stream of a Consumer, and the target itself otherwise.
	id, stream catalog.ObjectID
	// qualified is the validated name of the target with its namespace.
	qualified dberr.Ident
	// schema is the definition of the events of the target, which says
	// the partition of its events.
	schema *catalog.EventSchema
	// version is Meta's catalog version at the read.
	version logentry.LSN
}

// checkPartition returns the INVALID_REQUEST error of a request of the
// message message, such as SubscribeInit, whose tenant tn is not in the
// partition of the events of t, or nil when it is.
func (t eventTarget) checkPartition(tn tenant.Key, message dberr.Msg) error {
	_, has := tn.Get()
	if t.schema.TakesTenant(has, ids.TenantTypeID(tn.TypeID())) {
		return nil
	}
	fix := dberr.Sprintf("set the field tenant of %s to a tenant of its tenant type", message)
	if !t.schema.HasTenant() {
		fix = dberr.Sprintf("its events have no tenant, so omit the field tenant of %s", message)
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the tenant of the request is not in the partition of the events of the %s %s; %s", dberr.IdentOf(t.kind), t.qualified, fix))
}

// eventTarget returns the object name of one of the kinds kinds in the
// catalog of Meta: a name with its namespace, or a name in the namespace
// public. A name that no object of those kinds has fails with
// OBJECT_NOT_FOUND of the object kind notFound.
func (s *Service) eventTarget(name string, notFound catalog.ObjectKind, kinds ...catalog.ObjectKind) (eventTarget, error) {
	schema, object, ok := strings.Cut(name, ".")
	if !ok {
		schema, object = catalog.PublicName, name
	}
	schemaID, serr := types.ParseName("schema", schema)
	objectID, oerr := types.ParseName("object", object)
	if serr != nil || oerr != nil {
		var fields []dberr.FieldValue
		if fv, ok := catalog.ObjectTypeField(notFound.ObjectType()); ok {
			fields = append(fields, fv)
		}
		return eventTarget{}, dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the %s name is invalid", dberr.IdentOf(notFound)), fields...)
	}
	qualified := dberr.Qualified(dberr.IdentOf(schemaID), dberr.IdentOf(objectID))
	v, err := s.shards.OpenMetaView()
	if err != nil {
		return eventTarget{}, err
	}
	defer func() { _ = v.Close() }()
	get := catalog.Get(v.Get)
	missing := catalog.NotFoundKind(notFound, qualified)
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

// AddCredits adds n credits to w. It fails with INVALID_REQUEST when the
// credits of w would pass the largest uint64. After w was detached, it does
// nothing: w gets no more deliveries.
func (w *Worker) AddCredits(n uint64) error {
	s := w.sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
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

// Queued returns the number of deliveries buffered for w that Next has not
// yet returned.
func (w *Worker) Queued() int {
	s := w.sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(w.queue)
}

// Closed reports whether w has been detached.
func (w *Worker) Closed() bool {
	s := w.sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	return w.closed
}

// Next returns the next delivery of w. It waits until w has one, or ctx
// ends. A worker that the node detached gets LEADER_UNAVAILABLE.
func (w *Worker) Next(ctx context.Context) (Delivered, error) {
	s := w.sub.s
	for {
		s.mu.Lock()
		if len(w.queue) > 0 {
			d := w.queue[0]
			w.queue[0] = Delivered{}
			w.queue = w.queue[1:]
			s.mu.Unlock()
			return d, nil
		}
		closed := w.closed
		closeErr := w.closeErr
		s.mu.Unlock()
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
		case <-s.ctx.Done():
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
		w.sub.s.stopOnFailure(err)
	}
}

// detach takes w from the workers of its Consumer. When the Consumer has no
// worker left, it takes the Consumer from the service, so that the next
// attach registers a new dispatcher, and reports true: the caller closes the
// dispatcher.
func (w *Worker) detach() bool {
	sub := w.sub
	s := sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	w.closed = true
	sub.workers = slices.DeleteFunc(sub.workers, func(x *Worker) bool { return x == w })
	if len(sub.workers) > 0 {
		return false
	}
	return s.remove(sub)
}

func (sub *subscription) credits() uint64 {
	var total uint64
	for _, w := range sub.workers {
		total, _ = bits.Add64(total, w.credits, 0)
	}
	return total
}

func (sub *subscription) shards() ([]ids.ShardID, error) {
	return sub.s.eventShards(sub.tenant, sub.schedule)
}

func (sub *subscription) reads(shardID ids.ShardID) bool {
	shards, err := sub.shards()
	return err != nil || slices.Contains(shards, shardID)
}

func (sub *subscription) pickShard(shards []ids.ShardID) (ids.ShardID, bool) {
	for i := range shards {
		shID := shards[(sub.next+i)%len(shards)]
		if sub.ready[shID] {
			sub.next = (sub.next + i + 1) % len(shards)
			return shID, true
		}
	}
	return "", false
}

func (sub *subscription) readyShards(shards []ids.ShardID) uint64 {
	n := uint64(0)
	for _, shID := range shards {
		if sub.ready[shID] {
			n++
		}
	}
	return max(n, 1)
}

func (sub *subscription) step(ctx context.Context) (background.Next, error) {
	shards, err := sub.shards()
	if err != nil {
		return background.Next{}, fmt.Errorf("find the shard of the tenant of a worker of the consumer %s: %w", sub.name, err)
	}
	s := sub.s
	s.mu.Lock()
	var shID ids.ShardID
	var picked bool
	if credits := sub.credits(); credits > 0 {
		shID, picked = sub.pickShard(shards)
	}
	if !picked {
		s.mu.Unlock()
		return background.Next{}, nil
	}
	limit := int(min(max(sub.credits()/sub.readyShards(shards), 1), maxDeliverBatch))
	signals := sub.signals[shID]
	s.mu.Unlock()
	more, err := sub.deliver(ctx, shID, limit)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("deliver the events of the consumer %s on shard %q: %w", sub.name, shID, err)
		}
		more = false
	}
	if !more {
		// A signal during the request can come from an entry after the
		// decision of the request, so the shard stays ready after it.
		s.mu.Lock()
		if sub.signals[shID] == signals {
			sub.ready[shID] = false
		}
		s.mu.Unlock()
	}
	return background.Next{More: true}, nil
}

func (sub *subscription) failed(err error) {
	sub.s.stopOnFailure(err)
	s := sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range sub.workers {
		w.closed = true
		signal(w.signal)
	}
	sub.workers = nil
}

func (sub *subscription) deliver(ctx context.Context, shardID ids.ShardID, limit int) (more bool, err error) {
	op := commitrequest.ConsumerDeliver{Stream: sub.stream, Consumer: sub.id, Max: limit}
	if id, has := sub.tenant.Get(); has {
		op.Tenant = keyspace.ForTenant(ids.TenantTypeID(sub.tenant.TypeID()), id)
	}
	ans, err := sub.s.shards.Commit(ctx, shardID, op, keyspace.NoTenant())
	if err != nil {
		return false, err
	}
	if len(ans.Deliveries) == 0 {
		return ans.More, nil
	}
	if err := sub.s.shards.WaitApplied(ctx, shardID, ans.LSN); err != nil {
		return false, err
	}
	v, err := sub.s.shards.OpenShardView(shardID)
	if err != nil {
		return false, err
	}
	out := make([]Delivered, 0, len(ans.Deliveries))
	for _, d := range ans.Deliveries {
		typeName, _ := v.TenantTypeName(d.Tenant.TypeID())
		rawOpt, err := v.StreamEvent(d.Stream, d.Pos)
		if err != nil {
			return false, errors.Join(err, v.Close())
		}
		raw, ok := rawOpt.Get()
		if !ok {
			// The limits of the Stream deleted the event after its
			// delivery, which took the receipt back.
			continue
		}
		ev, err := logentry.DecodeStreamEvent(raw)
		if err != nil {
			return false, errors.Join(err, v.Close())
		}
		cols, _ := v.StreamColumns(d.Stream)
		values := make([]types.Value, len(cols))
		if err := access.DecodeEventColumnsInto(cols, nil, ev.Payload.Bytes(), values); err != nil {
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

func (sub *subscription) give(ds []Delivered) {
	s := sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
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
// TENANT_MISMATCH, and a receipt that does not decode, of the other kind of
// lease, of another object, or of a lease that is no longer held with
// RECEIPT_INVALID.
func (s *Service) Extend(ctx context.Context, l Lease, minCatalog LSN) error {
	if !s.shards.Ready() {
		return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog); err != nil {
		return err
	}
	notFound, kinds, receiptKind := catalog.KindConsumer, []catalog.ObjectKind{catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule}, streamkey.ReceiptDelivery
	if l.Kind == LeaseScheduled {
		notFound, kinds, receiptKind = catalog.KindStream, []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue}, streamkey.ReceiptScheduled
	}
	t, err := s.eventTarget(l.Target, notFound, kinds...)
	if err != nil {
		return err
	}
	if err := t.checkPartition(l.Tenant, dberr.Sprintf("ExtendRequest")); err != nil {
		return err
	}
	shID, err := s.partitionShard(l.Tenant)
	if err != nil {
		return err
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog, shID); err != nil {
		return err
	}
	id, has := l.Tenant.Get()
	tn := keyspace.NoTenant()
	if has {
		tn = keyspace.ForTenant(ids.TenantTypeID(l.Tenant.TypeID()), id)
		fenceOpt, err := s.shards.LookupTenantFence(tn.TypeID(), id)
		if err != nil {
			return err
		}
		if fenceID, fenced := fenceOpt.Get(); fenced {
			return s.shards.TenantFenced(l.Tenant, fenceID)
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
		op = commitrequest.StreamExtend{Stream: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, Token: r.Token.Raw(), LatestMicros: latestTimestampMicros}
	case LeaseDelivery:
		streamOpt, err := s.shards.ConsumerStream(shID, r.ObjectID)
		if err != nil {
			return err
		}
		stream, ok := streamOpt.Get()
		if !ok {
			return receiptInvalid()
		}
		op = commitrequest.ConsumerSettle{
			Stream: stream, Consumer: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token.Raw(),
			Action: commitrequest.SettleExtend, LatestMicros: latestTimestampMicros,
		}
	default:
		return fmt.Errorf("a lease has the kind %d, which has no meaning", l.Kind)
	}
	_, err = s.shards.Commit(ctx, shID, op, tn)
	if rejected, ok := errors.AsType[*commitrequest.FenceRejected](err); ok && rejected.Fenced {
		return s.shards.TenantFenced(l.Tenant, rejected.FenceID)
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

func receiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress and no scheduled event of the target that the request can extend")
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
