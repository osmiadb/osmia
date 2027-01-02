package delivery

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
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

// deliveryRetryInterval is the delay before a shard dispatcher retries after
// a transient *dberr.Error other than DISK_FULL.
const deliveryRetryInterval = 10 * time.Millisecond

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
	// Commit commits one Consumer stream operation on shardID with policy. When
	// tn has a tenant, the commit enforces the tenant's fence precondition.
	Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant, policy commitrequest.DiskFullPolicy) (commitrequest.Answer, error)
	// LookupTenantFence returns the fence ID of the tenant when it is fenced,
	// or opt.None when it is not.
	LookupTenantFence(typeID ids.TenantTypeID, tenantID string) (opt.Val[[16]byte], error)
	// TenantFenced returns the TENANT_FENCED error for tn and fenceID.
	TenantFenced(tn tenant.Key, fenceID [16]byte) error
	// AuthEnabled reports whether authentication is enabled on the node.
	AuthEnabled() bool
	// LoadMetaAuthSnapshot loads the current Meta auth catalog snapshot.
	LoadMetaAuthSnapshot() (authz.Snapshot, error)
	// WallNow returns the node wall-clock time used for credential expiry checks.
	WallNow() clock.Wall
}

// Config configures a Service.
type Config struct {
	Shards        ShardAccess
	Executor      *background.Executor
	StopOnFailure func(error)
	DiskFull      func() bool
	OnDelivered   func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery)
	OnClientWrite func() error
}

// Service holds the subscriptions of the Consumers, Queues, and Schedules of
// a node and serves Subscribe and Extend.
type Service struct {
	shards ShardAccess
	// dispatchers holds the dispatchers of the subscriptions, and those that
	// remove retired until their last step ended.
	dispatchers   *background.Group
	stopOnFailure func(error)
	diskFull      func() bool
	onDelivered   func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery)
	onClientWrite func() error

	mu sync.Mutex
	// subs holds the subscriptions of each Consumer, Queue, or Schedule with
	// workers, keyed by its qualified name and the tenant of its workers (the
	// zero Key for workers of every tenant). An object with no subscription
	// has no entry. remove takes a subscription out, and retires its
	// dispatcher.
	subs map[ids.ObjectID]map[subKey]*subscription
	// ctx ends when Stop stops the service.
	ctx    context.Context
	cancel context.CancelFunc
}

// New constructs a Service using cfg.
func New(cfg Config) *Service {
	diskFull := cfg.DiskFull
	if diskFull == nil {
		diskFull = func() bool { return false }
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		shards:        cfg.Shards,
		dispatchers:   cfg.Executor.NewGroup(),
		stopOnFailure: cfg.StopOnFailure,
		diskFull:      diskFull,
		onDelivered:   cfg.OnDelivered,
		onClientWrite: cfg.OnClientWrite,
		subs:          map[ids.ObjectID]map[subKey]*subscription{},
		ctx:           ctx,
		cancel:        cancel,
	}
}

// WakeAll wakes the dispatcher of every subscription so held deliveries
// resume after leaving DISK_FULL.
func (s *Service) WakeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sub := range s.all() {
		for _, sd := range sub.shardsOrder {
			sd.backoff = false
			sd.signals++
			sub.enqueueReadyLocked(sd)
		}
		sub.dispatchLocked(opt.None[ids.ShardID]())
	}
}

// Stop detaches each worker, and returns after the last step of each
// dispatcher ended, also of the ones that were retired before. It is the only
// method of Service that waits for a step of a dispatcher. After Stop, a
// worker that attaches is closed at once, and gets no dispatcher.
func (s *Service) Stop() error {
	s.mu.Lock()
	s.cancel()
	for _, sub := range s.all() {
		sub.detachLocked(nil, nil)
	}
	s.mu.Unlock()
	return s.dispatchers.Close()
}

// DetachShard detaches with closeErr each worker that reads shardID, and
// retires the dispatchers of their subscriptions: every worker for Meta,
// whose catalog each Consumer reads, and the workers of the subscriptions
// whose events are on shardID for a Data Shard. A worker that attaches
// later gets a new subscription.
func (s *Service) DetachShard(shardID ids.ShardID, closeErr error) {
	metaID := s.shards.MetaShard()
	s.mu.Lock()
	candidates := s.all()
	s.mu.Unlock()
	for _, sub := range candidates {
		if shardID == metaID || sub.reads(shardID) {
			sub.detach(closeErr)
		}
	}
}

type subKey struct {
	schema string
	object string
	tenant tenant.Key
}

type subBinding struct {
	id     ids.ObjectID
	kind   catalog.ObjectKind
	schema string
	object string
}

func compareSubKey(a, b subKey) int {
	if c := cmp.Compare(a.schema, b.schema); c != 0 {
		return c
	}
	if c := cmp.Compare(a.object, b.object); c != 0 {
		return c
	}
	if c := cmp.Compare(a.tenant.TypeID(), b.tenant.TypeID()); c != 0 {
		return c
	}
	x, _ := a.tenant.Get()
	y, _ := b.tenant.Get()
	return cmp.Compare(x, y)
}

func compareSubBinding(a, b subBinding) int {
	if c := cmp.Compare(a.id, b.id); c != 0 {
		return c
	}
	if c := cmp.Compare(a.kind, b.kind); c != 0 {
		return c
	}
	if c := cmp.Compare(a.schema, b.schema); c != 0 {
		return c
	}
	return cmp.Compare(a.object, b.object)
}

// DetachInvalid detaches with OBJECT_NOT_FOUND the workers of every
// subscription whose (id, kind, schema, object) binding valid reports as no
// longer valid, and removes only those matching subscriptions. It evaluates
// valid outside s.mu, and stops at the first error of valid. The apply of an
// entry calls it, so it does not wait for a step of a dispatcher.
func (s *Service) DetachInvalid(valid func(id ids.ObjectID, kind catalog.ObjectKind, schema, object string) (bool, error)) error {
	s.mu.Lock()
	seen := map[subBinding]struct{}{}
	for _, byKey := range s.subs {
		for sub := range maps.Values(byKey) {
			seen[subBinding{id: sub.id, kind: sub.kind, schema: sub.schema, object: sub.object}] = struct{}{}
		}
	}
	bindings := slices.SortedFunc(maps.Keys(seen), compareSubBinding)
	s.mu.Unlock()
	var evicts []evictCall
	for _, b := range bindings {
		ok, err := valid(b.id, b.kind, b.schema, b.object)
		if err != nil {
			runEvicts(evicts)
			return err
		}
		if ok {
			continue
		}
		s.mu.Lock()
		byKey := s.subs[b.id]
		var keys []subKey
		for k, sub := range byKey {
			if sub.kind == b.kind && sub.schema == b.schema && sub.object == b.object {
				keys = append(keys, k)
			}
		}
		slices.SortFunc(keys, compareSubKey)
		for _, k := range keys {
			sub := byKey[k]
			evicts = sub.detachLocked(catalog.NotFoundKind(sub.kind, sub.nameIdent), evicts)
		}
		s.mu.Unlock()
	}
	runEvicts(evicts)
	return nil
}

// Ready records that the Consumers consumers can have events to deliver on
// shardID.
func (s *Service) Ready(shardID ids.ShardID, consumers []ids.ObjectID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range consumers {
		for _, sub := range s.subsOf(id) {
			sd, ok := sub.shardsByID[shardID]
			if !ok {
				continue
			}
			sd.ready = true
			sd.signals++
			sd.backoff = false
			sub.enqueueReadyLocked(sd)
			sub.dispatchLocked(opt.None[ids.ShardID]())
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

// SubscriptionValid reports whether schema.object in the catalog read by get
// still resolves to (kind, id) with a matching Consumer, Queue, or Schedule
// descriptor. A catalog read error is returned instead of reporting absence.
func SubscriptionValid(get func([]byte) ([]byte, bool, error), id catalog.ObjectID, kind catalog.ObjectKind, schema, object string) (bool, error) {
	valid, _, err := subscriptionState(get, id, kind, schema, object)
	return valid, err
}

func subscriptionState(get func([]byte) ([]byte, bool, error), id catalog.ObjectID, kind catalog.ObjectKind, schema, object string) (valid bool, maxDeliver uint64, err error) {
	cat := catalog.Get(get)
	ns, found, err := cat.Name(catalog.NoNamespace, schema)
	if err != nil || !found || ns.Kind != catalog.KindNamespace {
		return false, 0, err
	}
	target, found, err := cat.Name(ns.ID, object)
	if err != nil || !found || target.ID != id || target.Kind != kind {
		return false, 0, err
	}
	d, found, err := cat.Descriptor(id)
	if err != nil || !found {
		return false, 0, err
	}
	md, ok := descriptorMaxDeliver(d, kind)
	if !ok {
		return false, 0, nil
	}
	return true, md, nil
}

func descriptorMaxDeliver(d catalog.Descriptor, kind catalog.ObjectKind) (uint64, bool) {
	switch d := d.(type) {
	case *catalog.Consumer:
		return d.MaxDeliver, kind == catalog.KindConsumer
	case *catalog.Queue:
		return d.MaxDeliver, kind == catalog.KindQueue
	case *catalog.Schedule:
		return d.MaxDeliver, kind == catalog.KindSchedule
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Stream, *catalog.Event:
		return 0, false
	default:
		return 0, false
	}
}

// all returns the subscriptions of the service in the order of subsOf. The
// caller holds s.mu.
func (s *Service) all() []*subscription {
	var out []*subscription
	for _, id := range slices.Sorted(maps.Keys(s.subs)) {
		out = append(out, s.subsOf(id)...)
	}
	return out
}

// subsOf returns the subscriptions of id in deterministic order of qualified
// name and tenant. The caller holds s.mu.
func (s *Service) subsOf(id ids.ObjectID) []*subscription {
	byKey := s.subs[id]
	keys := slices.SortedFunc(maps.Keys(byKey), compareSubKey)
	out := make([]*subscription, len(keys))
	for i, k := range keys {
		out[i] = byKey[k]
	}
	return out
}

// remove takes sub from the subscriptions of the service, when it is there,
// and retires its dispatcher. It does not wait for the step of the dispatcher
// in flight: that step can wait for the token of an Adjudicator, and a run
// alone that holds the token can wait until Meta applied its last entry, so a
// wait here would stop Meta when the apply of an entry removes sub. The step
// finds no worker of sub, so what it still delivers stays in progress until
// its ack_wait passes. The caller holds s.mu.
func (s *Service) remove(sub *subscription) {
	byKey := s.subs[sub.id]
	k := sub.key()
	if byKey[k] != sub {
		return
	}
	delete(byKey, k)
	if len(byKey) == 0 {
		delete(s.subs, sub.id)
	}
	for _, sd := range sub.shardsOrder {
		sd.queued = false
		sd.reserved = 0
		sd.backoff = false
		sd.emptyMore = false
		sd.task.Retire()
	}
	sub.readyQueue.reset()
	sub.deliveredQueue.reset()
	sub.inFlightCredits = 0
}

func (s *Service) newWorker(onEvict func(error)) *Worker {
	return &Worker{s: s, onEvict: onEvict, signal: make(chan struct{}, 1)}
}

// attach adds w to the subscription of (id, kind, schema, object) on stream
// for the tenant tn, or for every tenant with the zero Key, and registers one
// dispatcher task per shard that can hold its events when it has none. It
// rejects attachment when w was already failed before attach acquired s.mu.
// After the service stopped, w is marked closed.
func (s *Service) attach(w *Worker, id ids.ObjectID, stream logentry.StreamID, kind catalog.ObjectKind, schema, object string, nameIdent dberr.Ident, tn tenant.Key, hasTenant bool, maxDeliver uint64) error {
	shards, err := s.eventShards(tn, kind == catalog.KindSchedule, hasTenant)
	if err != nil {
		return err
	}
	name := nameIdent.String()
	k := subKey{schema: schema, object: object, tenant: tn}
	info := SubscribeInfo{Target: name, MaxDeliver: maxDeliver}
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.closed {
		if w.closeErr != nil {
			return w.closeErr
		}
		return dberr.New(reasons.LeaderUnavailable, "the server stops, so it accepts no new subscription; connect again")
	}
	sub, ok := s.subs[id][k]
	if !ok {
		if s.ctx.Err() != nil {
			w.info, w.closed = info, true
			return nil
		}
		sub = &subscription{
			s:              s,
			id:             id,
			stream:         stream,
			kind:           kind,
			schema:         schema,
			object:         object,
			name:           name,
			nameIdent:      nameIdent,
			tenant:         tn,
			hasTenant:      hasTenant,
			shardsOrder:    make([]*shardDispatcher, 0, len(shards)),
			shardsByID:     make(map[ids.ShardID]*shardDispatcher, len(shards)),
			readyQueue:     newShardQueue(len(shards)),
			deliveredQueue: newShardQueue(len(shards)),
		}
		for _, shID := range shards {
			taskName := "dispatcher of the consumer " + name
			if len(shards) > 1 {
				taskName += " on shard " + string(shID)
			}
			sd := &shardDispatcher{id: shID}
			sd.task = s.dispatchers.Register(taskName, background.Autonomous, func(ctx context.Context) (background.Next, error) {
				return sub.stepShard(ctx, sd)
			}, sub.failed)
			sub.shardsOrder = append(sub.shardsOrder, sd)
			sub.shardsByID[shID] = sd
		}
		if s.subs[id] == nil {
			s.subs[id] = map[subKey]*subscription{}
		}
		s.subs[id][k] = sub
	}
	w.sub, w.info = sub, info
	sub.workers = append(sub.workers, w)
	for _, sd := range sub.shardsOrder {
		sd.ready = true
		sd.signals++
		sd.backoff = false
		sub.enqueueReadyLocked(sd)
	}
	sub.dispatchLocked(opt.None[ids.ShardID]())
	return nil
}

// shardDispatcher holds the per-shard dispatcher task and scheduling state of
// a subscription. id and task are immutable after registration; the remaining
// fields are guarded by Service.mu. When ready is true on an active
// subscription, exactly one of queued, reserved > 0, or backoff holds. When
// ready is false, queued is false, reserved is 0, backoff is false, and
// emptyMore is false.
type shardDispatcher struct {
	id        ids.ShardID
	task      background.Member
	ready     bool
	queued    bool
	signals   uint64
	backoff   bool
	emptyMore bool
	reserved  uint64
}

// shardQueue is a fixed-capacity FIFO ring buffer of shardDispatchers.
type shardQueue struct {
	buf  []*shardDispatcher
	head int
	len  int
}

func newShardQueue(n int) shardQueue {
	return shardQueue{buf: make([]*shardDispatcher, n)}
}

func (q *shardQueue) push(sd *shardDispatcher) {
	idx := (q.head + q.len) % len(q.buf)
	q.buf[idx] = sd
	q.len++
}

func (q *shardQueue) pop() (*shardDispatcher, bool) {
	if q.len == 0 {
		return nil, false
	}
	sd := q.buf[q.head]
	q.buf[q.head] = nil
	q.head = (q.head + 1) % len(q.buf)
	q.len--
	return sd, true
}

func (q *shardQueue) reset() {
	clear(q.buf)
	q.buf = nil
	q.head = 0
	q.len = 0
}

// subscription is a Consumer, Queue, or Schedule with workers, bound to one
// qualified name and tenant (or every tenant when tenant is zero). Each shard
// that can hold its events owns a dispatcher task so a slow or failing shard
// does not stall delivery on another shard when unreserved credits remain.
type subscription struct {
	s         *Service
	id        ids.ObjectID
	stream    logentry.StreamID
	kind      catalog.ObjectKind
	schema    string
	object    string
	name      string
	nameIdent dberr.Ident
	// tenant is the tenant of the workers, or the zero Key for the workers
	// of every tenant. hasTenant reports whether the target's event schema
	// has a TENANT KEY.
	tenant    tenant.Key
	hasTenant bool
	// shardsOrder holds one dispatcher per eligible shard in sorted shard ID
	// order so wakes and retires are deterministic. shardsByID indexes it by
	// shard ID.
	shardsOrder []*shardDispatcher
	shardsByID  map[ids.ShardID]*shardDispatcher
	// The fields below are under s.mu. readyQueue and deliveredQueue are
	// fixed-capacity FIFO ring buffers of ready shards awaiting round-robin
	// credit reservation; readyQueue holds shards that have not yet delivered
	// in the current turn (including one-shot empty-More continuations) and
	// deliveredQueue holds shards that already delivered and wait behind
	// readyQueue. queued holds iff a shard appears once across both queues.
	// inFlightCredits equals the sum of reserved across shardsOrder so
	// concurrent shard tasks never pull past worker credits.
	workers         []*Worker
	turn            int
	readyQueue      shardQueue
	deliveredQueue  shardQueue
	inFlightCredits uint64
}

func (sub *subscription) key() subKey {
	return subKey{schema: sub.schema, object: sub.object, tenant: sub.tenant}
}

type evictCall struct {
	fn  func(error)
	err error
}

func runEvicts(list []evictCall) {
	for _, ev := range list {
		if ev.fn != nil {
			ev.fn(ev.err)
		}
	}
}

func (sub *subscription) detach(closeErr error) {
	s := sub.s
	s.mu.Lock()
	evicts := sub.detachLocked(closeErr, nil)
	s.mu.Unlock()
	runEvicts(evicts)
}

func (sub *subscription) detachLocked(closeErr error, evicts []evictCall) []evictCall {
	for _, w := range sub.workers {
		evicts = w.failLocked(closeErr, evicts)
	}
	sub.workers = nil
	sub.s.remove(sub)
	return evicts
}

// SubscribeInfo holds the canonical qualified target name and max_deliver
// observed when a worker attached.
type SubscribeInfo struct {
	Target     string
	MaxDeliver uint64
}

// Subscribe attaches a worker to name for tn using cap and binding.
// cap.CheckTenant(tn) and binding validity are checked first; a loopback cap
// fails closed with INTERNAL when AuthEnabled is true and requires
// LoopbackBinding with a non-nil evict callback, and an authenticated cap
// requires RegisteredBinding with non-nil register and evict callbacks.
// Authorization is verified against Meta's live auth snapshot strictly before
// shard resolution, Data Shard catch-up, or worker attachment.
func (s *Service) Subscribe(ctx context.Context, name string, tn tenant.Key, minCatalog LSN, cap auth.ConsumeCap, binding StreamBinding) (*Worker, error) {
	if err := cap.CheckTenant(tn); err != nil {
		return nil, err
	}
	isLoopback := cap.Principal().IsLoopback()
	rb, err := resolveBinding(isLoopback, s.shards.AuthEnabled(), binding)
	if err != nil {
		return nil, err
	}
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
	var lp auth.LivePrincipal
	if !isLoopback {
		lp, err = s.verifyLive(cap.Principal())
		if err != nil {
			return nil, err
		}
		if err := requireUnboundForGlobal(lp, t.schema.HasTenant()); err != nil {
			return nil, err
		}
	}
	if _, has := tn.Get(); has {
		if err := t.checkPartition(tn, dberr.Sprintf("SubscribeInit")); err != nil {
			return nil, err
		}
	}
	privTarget, err := catalog.EventPrivilegeTarget(t.kind, t.schemaName, t.objectName)
	if err != nil {
		return nil, err
	}
	hasTenant, tenantType := t.schema.HasTenant(), t.schema.TenantType
	recheck := func(lp auth.LivePrincipal) error {
		return authorizeConsume(lp, privTarget, hasTenant, tenantType, tn)
	}
	if !isLoopback {
		if err := recheck(lp); err != nil {
			return nil, err
		}
	}
	shards, err := s.eventShards(tn, t.kind == catalog.KindSchedule, hasTenant)
	if err != nil {
		return nil, err
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog, shards...); err != nil {
		return nil, err
	}
	w := s.newWorker(rb.evict)
	var unreg func()
	if rb.register != nil {
		unreg, err = rb.register(w.Fail, recheck)
		if err != nil {
			return nil, err
		}
	}
	cleanup := func() {
		w.Close()
		if unreg != nil {
			unreg()
		}
	}
	if err := s.attach(w, t.id, t.stream, t.kind, t.schemaName, t.objectName, t.qualified, tn, hasTenant, t.maxDeliver); err != nil {
		if unreg != nil {
			unreg()
		}
		return nil, err
	}
	// A term that ended before the attach did not detach the worker.
	if err := s.shards.Leading(s.shards.MetaShard()); err != nil {
		werr := w.Err()
		cleanup()
		if werr != nil {
			return nil, werr
		}
		return nil, err
	}
	for _, shID := range shards {
		if err := s.shards.Leading(shID); err != nil {
			werr := w.Err()
			cleanup()
			if werr != nil {
				return nil, werr
			}
			return nil, err
		}
	}
	if s.shards.MetaCatalogVersion() > t.version {
		valid, maxDeliver, err := s.revalidate(t.id, t.kind, t.schemaName, t.objectName)
		if err != nil {
			werr := w.Err()
			cleanup()
			if werr != nil {
				return nil, werr
			}
			return nil, err
		}
		if !valid {
			werr := w.Err()
			cleanup()
			if werr != nil {
				return nil, werr
			}
			return nil, catalog.NotFoundKind(t.kind, t.qualified)
		}
		if closed, closeErr := w.refreshMaxDeliver(maxDeliver); closed {
			cleanup()
			if closeErr != nil {
				return nil, closeErr
			}
			if s.ctx.Err() != nil {
				return nil, dberr.New(reasons.LeaderUnavailable, "the server stops, so it accepts no new subscription; connect again")
			}
			return nil, catalog.NotFoundKind(t.kind, t.qualified)
		}
	}
	return w, nil
}

// eventShards returns the Data Shards that can hold events for a worker of tn:
// the Global Shard for a Schedule or a non-tenant target, the owning shard for
// a single-tenant worker, and the tenant Data Shards (excluding the Global
// Shard) for a multi-tenant wildcard worker.
func (s *Service) eventShards(tn tenant.Key, schedule, hasTenant bool) ([]ids.ShardID, error) {
	if schedule || !hasTenant {
		return []ids.ShardID{s.shards.GlobalShard()}, nil
	}
	if _, has := tn.Get(); !has {
		all := s.shards.DataShards()
		global := s.shards.GlobalShard()
		out := make([]ids.ShardID, 0, len(all))
		for _, shID := range all {
			if shID != global {
				out = append(out, shID)
			}
		}
		slices.Sort(out)
		return out, nil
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
	return s.shards.ShardForTenant(tn.TypeID(), id)
}

// revalidate rechecks that (id, kind, schema, object) is still valid in Meta
// and returns its current max_deliver when valid.
func (s *Service) revalidate(id catalog.ObjectID, kind catalog.ObjectKind, schema, object string) (valid bool, maxDeliver uint64, err error) {
	v, err := s.shards.OpenMetaView()
	if err != nil {
		return false, 0, err
	}
	valid, maxDeliver, err = subscriptionState(v.Get, id, kind, schema, object)
	err = errors.Join(err, v.Close())
	return valid, maxDeliver, err
}

// eventTarget is a Consumer, a Queue, a Stream, or a Schedule that a request
// names, as the catalog of Meta has it.
type eventTarget struct {
	kind catalog.ObjectKind
	// id is the object ID of the target, and stream the object ID of its
	// Stream: the Stream of a Consumer, and the target itself otherwise.
	id, stream catalog.ObjectID
	// schemaName and objectName are the validated namespace and object names.
	schemaName, objectName string
	// qualified is the validated name of the target with its namespace.
	qualified dberr.Ident
	// schema is the definition of the events of the target, which says
	// the partition of its events.
	schema *catalog.EventSchema
	// maxDeliver is the max_deliver policy of a Consumer, Queue, or Schedule.
	maxDeliver uint64
	// version is Meta's catalog version at the read.
	version logentry.LSN
}

// checkPartition returns the INVALID_REQUEST error of a request of the
// message message, such as SubscribeInit, whose tenant tn is not in the
// partition of the events of t, or nil when it is.
func (t eventTarget) checkPartition(tn tenant.Key, message dberr.Msg) error {
	_, has := tn.Get()
	if t.schema.TakesTenant(has, tn.TypeID()) {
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
func (s *Service) eventTarget(name string, notFound catalog.ObjectKind, kinds ...catalog.ObjectKind) (_ eventTarget, err error) {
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
	defer func() { err = errors.Join(err, v.Close()) }()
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
	if !found {
		return eventTarget{}, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, a stream, or a schedule", target.ID)
	}
	out := eventTarget{kind: target.Kind, id: target.ID, stream: target.ID, schemaName: schema, objectName: object, qualified: qualified, version: v.CatalogVersion()}
	switch d := d.(type) {
	case *catalog.Consumer:
		st, ok, err := get.Descriptor(d.Stream)
		if err != nil {
			return eventTarget{}, err
		}
		if s, isStream := st.(*catalog.Stream); ok && isStream {
			out.stream, out.schema, out.maxDeliver = d.Stream, &s.Schema, d.MaxDeliver
			return out, nil
		}
	case *catalog.Queue:
		out.schema, out.maxDeliver = &d.Schema, d.MaxDeliver
		return out, nil
	case *catalog.Stream:
		out.schema = &d.Schema
		return out, nil
	case *catalog.Schedule:
		out.schema, out.maxDeliver = d.Events(), d.MaxDeliver
		return out, nil
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Event:
	}
	return eventTarget{}, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, a stream, or a schedule", target.ID)
}

func (sub *subscription) credits() uint64 {
	var total uint64
	for _, w := range sub.workers {
		total, _ = bits.Add64(total, w.credits, 0)
	}
	return total
}

func (sub *subscription) shards() ([]ids.ShardID, error) {
	return sub.s.eventShards(sub.tenant, sub.kind == catalog.KindSchedule, sub.hasTenant)
}

func (sub *subscription) reads(shardID ids.ShardID) bool {
	shards, err := sub.shards()
	return err != nil || slices.Contains(shards, shardID)
}

func (sub *subscription) enqueueInLocked(q *shardQueue, sd *shardDispatcher) {
	if len(q.buf) == 0 || !sd.ready || sd.queued || sd.reserved > 0 || sd.backoff {
		return
	}
	q.push(sd)
	sd.queued = true
}

func (sub *subscription) enqueueReadyLocked(sd *shardDispatcher) {
	sub.enqueueInLocked(&sub.readyQueue, sd)
}

func (sub *subscription) enqueueDeliveredLocked(sd *shardDispatcher) {
	sub.enqueueInLocked(&sub.deliveredQueue, sd)
}

func (sub *subscription) queuedLenLocked() int {
	return sub.readyQueue.len + sub.deliveredQueue.len
}

func (sub *subscription) popNextLocked() (*shardDispatcher, bool) {
	if sd, ok := sub.readyQueue.pop(); ok {
		sd.queued = false
		return sd, true
	}
	if sd, ok := sub.deliveredQueue.pop(); ok {
		sd.queued = false
		return sd, true
	}
	return nil, false
}

func (sub *subscription) dispatchLocked(skip opt.Val[ids.ShardID]) {
	if sub.s.diskFull() {
		return
	}
	total := sub.credits()
	skipID, hasSkip := skip.Get()
	for sub.queuedLenLocked() > 0 && total > sub.inFlightCredits {
		sd, ok := sub.popNextLocked()
		if !ok {
			return
		}
		if !sd.ready || sd.backoff || sd.reserved > 0 {
			continue
		}
		avail := total - sub.inFlightCredits
		readyCount := uint64(1 + sub.queuedLenLocked())
		q, r := avail/readyCount, avail%readyCount
		if r > 0 {
			q++
		}
		limit := int(min(q, avail, maxDeliverBatch))
		sd.reserved = uint64(limit)
		sub.inFlightCredits += uint64(limit)
		if !hasSkip || sd.id != skipID {
			sd.task.Wake()
		}
	}
}

func (sub *subscription) finishDeliverLocked(sd *shardDispatcher, signals uint64, more, delivered bool) {
	if !more && sd.signals == signals {
		sd.emptyMore = false
		sd.ready = false
	} else {
		sd.ready = true
		switch {
		case delivered:
			sd.emptyMore = false
			sub.enqueueDeliveredLocked(sd)
		case more && !sd.emptyMore:
			// Keep a single empty More continuation (such as initial scheduler
			// loading) ahead of shards that already delivered in this round.
			sd.emptyMore = true
			sub.enqueueReadyLocked(sd)
		case more:
			sd.emptyMore = false
			sub.enqueueDeliveredLocked(sd)
		default:
			sd.emptyMore = false
			sub.enqueueReadyLocked(sd)
		}
	}
	sub.dispatchLocked(opt.None[ids.ShardID]())
}

func isDiskFull(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && de.Reason() == reasons.DiskFull
}

func isTransientDeliverError(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && de.Reason() != reasons.DiskFull
}

func (sub *subscription) stepShard(ctx context.Context, sd *shardDispatcher) (background.Next, error) {
	s := sub.s
	full := s.diskFull()
	s.mu.Lock()
	if sd.backoff {
		sd.backoff = false
		sub.enqueueReadyLocked(sd)
	}
	if full {
		if sd.reserved > 0 {
			sub.inFlightCredits -= sd.reserved
			sd.reserved = 0
		}
		sub.enqueueReadyLocked(sd)
		sub.dispatchLocked(opt.None[ids.ShardID]())
		s.mu.Unlock()
		return background.Idle(), nil
	}
	if sd.reserved == 0 {
		sub.dispatchLocked(opt.Some(sd.id))
		if sd.reserved == 0 {
			s.mu.Unlock()
			return background.Idle(), nil
		}
	}
	if total := sub.credits(); total < sub.inFlightCredits {
		cut := min(sd.reserved, sub.inFlightCredits-total)
		sd.reserved -= cut
		sub.inFlightCredits -= cut
		if sd.reserved == 0 {
			sub.enqueueReadyLocked(sd)
			sub.dispatchLocked(opt.None[ids.ShardID]())
			s.mu.Unlock()
			return background.Idle(), nil
		}
	}
	limit := int(sd.reserved)
	signals := sd.signals
	s.mu.Unlock()

	shouldBackoff, err := sub.deliver(ctx, sd, limit, signals)
	if err != nil {
		if ctx.Err() != nil {
			return background.Idle(), ctx.Err()
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			return background.Idle(), fmt.Errorf("deliver the events of the consumer %s on shard %q: %w", sub.name, sd.id, err)
		}
		if de.Reason() == reasons.DiskFull {
			// Keep sd.ready true so WakeAll resumes delivery on recovery.
			return background.Idle(), nil
		}
		if shouldBackoff {
			// Keep sd.ready true and retry after a short backoff so a transient
			// failure never strands events committed before Subscribe.
			return background.After(deliveryRetryInterval), nil
		}
		// A fresh Ready arrived during the failing commit; dispatchLocked
		// already woke this shard if credits remain.
		return background.Idle(), nil
	}
	return background.Idle(), nil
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

func (sub *subscription) deliver(ctx context.Context, sd *shardDispatcher, limit int, signals uint64) (shouldBackoff bool, err error) {
	shardID := sd.id
	var more bool
	released := false
	defer func() {
		if !released {
			shouldBackoff = sub.releaseCredits(ctx.Err() != nil, sd, signals, err == nil && more, err)
		}
	}()
	op := commitrequest.ConsumerDeliver{Stream: sub.stream, Consumer: sub.id, Max: limit}
	if id, has := sub.tenant.Get(); has {
		op.Tenant = keyspace.ForTenant(sub.tenant.TypeID(), id)
	}
	if sub.s.onClientWrite != nil {
		if err := sub.s.onClientWrite(); err != nil {
			return false, err
		}
	}
	ans, err := sub.s.shards.Commit(ctx, shardID, op, keyspace.NoTenant(), commitrequest.DiskFullRejectClient)
	if err != nil {
		return false, err
	}
	if len(ans.Deliveries) == 0 {
		more = ans.More
		return false, nil
	}
	if sub.s.onDelivered != nil {
		sub.s.onDelivered(shardID, ans.LSN, ans.CommitTime, ans.Deliveries)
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
		if err := codec.DecodeEventColumnsInto(cols, nil, ev.Payload.Bytes(), values); err != nil {
			return false, errors.Join(fmt.Errorf("the event %d of the stream %d: %w", d.Seq, d.Stream, err), v.Close())
		}
		tenant := opt.None[DeliveredTenant]()
		if tenantID, hasTenant := d.Tenant.ID(); hasTenant {
			tenant = opt.Some(DeliveredTenant{TypeID: d.Tenant.TypeID(), TypeName: typeName, ID: tenantID})
		}
		tick := opt.None[DeliveredTick]()
		if ev.HasTick {
			tick = opt.Some(DeliveredTick{ScheduledAt: time.UnixMicro(ev.ScheduledAt).UTC(), Trigger: ev.Trigger})
		}
		orderingKey, _ := d.OrderingKey.Get()
		out = append(out, Delivered{
			Receipt: d.Receipt, EventID: d.EventID, Seq: d.Seq, EmittedAt: d.EmittedAt.Time(),
			Tenant:       tenant,
			DeliverCount: d.DeliverCount, DeferCount: d.DeferCount, RedriveCount: d.RedriveCount,
			Headers: ev.Headers, Columns: cols, Values: values, CausedBy: ev.CausedBy,
			OrderingKey: orderingKey, AckWait: time.Duration(d.AckWaitMicros) * time.Microsecond, MaxDeliver: d.MaxDeliver,
			Tick: tick,
		})
	}
	if err := v.Close(); err != nil {
		return false, err
	}
	more = ans.More || len(ans.Deliveries) == limit
	sub.give(sd, out, signals, more)
	released = true
	return false, nil
}

func (sub *subscription) releaseCredits(ctxEnded bool, sd *shardDispatcher, signals uint64, more bool, err error) (shouldBackoff bool) {
	s := sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if sd.reserved == 0 {
		return false
	}
	sub.inFlightCredits -= sd.reserved
	sd.reserved = 0
	switch {
	case err == nil:
		sub.finishDeliverLocked(sd, signals, more, false)
		return false
	case isDiskFull(err):
		sd.emptyMore = false
		sd.ready = true
		sub.enqueueReadyLocked(sd)
		if sd.signals != signals {
			sub.dispatchLocked(opt.None[ids.ShardID]())
		}
		return false
	case !ctxEnded && isTransientDeliverError(err):
		sd.emptyMore = false
		if sd.signals != signals {
			sd.backoff = false
			sd.ready = true
			sub.enqueueReadyLocked(sd)
			sub.dispatchLocked(opt.None[ids.ShardID]())
			return false
		}
		sd.backoff = true
		sub.dispatchLocked(opt.None[ids.ShardID]())
		return true
	default:
		sd.emptyMore = false
		sd.ready = false
		sub.dispatchLocked(opt.None[ids.ShardID]())
		return false
	}
}

func (sub *subscription) give(sd *shardDispatcher, ds []Delivered, signals uint64, more bool) {
	s := sub.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if sd.reserved == 0 {
		return
	}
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
			break
		}
		w.credits--
		w.queue = append(w.queue, d)
		signal(w.signal)
	}
	sub.inFlightCredits -= sd.reserved
	sd.reserved = 0
	sub.finishDeliverLocked(sd, signals, more, true)
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
