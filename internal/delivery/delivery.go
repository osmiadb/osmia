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
	// Now returns the node clock time used for credential expiry checks.
	Now() time.Time
}

// Config configures a Service.
type Config struct {
	Shards        ShardAccess
	Executor      *background.Executor
	StopOnFailure func(error)
	DiskFull      func() bool
	OnDelivered   func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery)
}

// Service holds the subscriptions of the Consumers, Queues, and Schedules of
// a node and serves Subscribe and Extend.
type Service struct {
	shards        ShardAccess
	executor      *background.Executor
	stopOnFailure func(error)
	diskFull      func() bool
	onDelivered   func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery)

	mu sync.Mutex
	// subs holds the subscriptions of each Consumer, Queue, or Schedule with
	// workers, keyed by its qualified name and the tenant of its workers (the
	// zero Key for workers of every tenant). An object with no subscription
	// has no entry.
	subs map[ids.ObjectID]map[subKey]*subscription
	// live holds the subscriptions whose dispatcher is registered: those of
	// subs, and those that left subs while their dispatcher closes.
	live map[*subscription]bool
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
		executor:      cfg.Executor,
		stopOnFailure: cfg.StopOnFailure,
		diskFull:      diskFull,
		onDelivered:   cfg.OnDelivered,
		subs:          map[ids.ObjectID]map[subKey]*subscription{},
		live:          map[*subscription]bool{},
		ctx:           ctx,
		cancel:        cancel,
	}
}

// WakeAll wakes every live subscription dispatcher so held deliveries resume
// after leaving DISK_FULL.
func (s *Service) WakeAll() {
	s.mu.Lock()
	for sub := range s.live {
		sub.wake()
	}
	s.mu.Unlock()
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
// valid outside s.mu, does not wait to close dispatchers, and returns the
// detached subscriptions (including any already detached when valid returns
// an error) for CloseDispatchers.
func (s *Service) DetachInvalid(valid func(id ids.ObjectID, kind catalog.ObjectKind, schema, object string) (bool, error)) ([]*Subscription, error) {
	s.mu.Lock()
	seen := map[subBinding]struct{}{}
	for _, byKey := range s.subs {
		for sub := range maps.Values(byKey) {
			seen[subBinding{id: sub.id, kind: sub.kind, schema: sub.schema, object: sub.object}] = struct{}{}
		}
	}
	bindings := slices.SortedFunc(maps.Keys(seen), compareSubBinding)
	s.mu.Unlock()
	var gone []*Subscription
	var evicts []evictCall
	for _, b := range bindings {
		ok, err := valid(b.id, b.kind, b.schema, b.object)
		if err != nil {
			runEvicts(evicts)
			return gone, err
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
			gone = append(gone, &Subscription{sub: sub})
		}
		s.mu.Unlock()
	}
	runEvicts(evicts)
	return gone, nil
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
	default:
		return 0, false
	}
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

// remove takes sub from the subscriptions of the service, when it is there.
// The caller holds s.mu.
func (s *Service) remove(sub *subscription) bool {
	byKey := s.subs[sub.id]
	k := sub.key()
	if byKey[k] != sub {
		return false
	}
	delete(byKey, k)
	if len(byKey) == 0 {
		delete(s.subs, sub.id)
	}
	return true
}

func (s *Service) newWorker(onEvict func(error)) *Worker {
	return &Worker{s: s, onEvict: onEvict, signal: make(chan struct{}, 1)}
}

// attach adds w to the subscription of (id, kind, schema, object) on stream
// for the tenant tn, or for every tenant with the zero Key, and registers its
// dispatcher when it has none. It rejects attachment when w was already failed
// before attach acquired s.mu. After the service stopped, w is marked closed.
func (s *Service) attach(w *Worker, id ids.ObjectID, stream logentry.StreamID, kind catalog.ObjectKind, schema, object string, nameIdent dberr.Ident, tn tenant.Key, maxDeliver uint64) error {
	dataShards := s.shards.DataShards()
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
		sub = &subscription{
			s:         s,
			id:        id,
			stream:    stream,
			kind:      kind,
			schema:    schema,
			object:    object,
			name:      name,
			nameIdent: nameIdent,
			tenant:    tn,
			ready:     map[ids.ShardID]bool{},
			signals:   map[ids.ShardID]uint64{},
		}
		if s.ctx.Err() != nil {
			w.sub, w.info, w.closed = sub, info, true
			return nil
		}
		sub.task = s.executor.Register("dispatcher of the consumer "+name, background.Autonomous, sub.step, sub.failed)
		if s.subs[id] == nil {
			s.subs[id] = map[subKey]*subscription{}
		}
		s.subs[id][k] = sub
		s.live[sub] = true
	}
	w.sub, w.info = sub, info
	sub.workers = append(sub.workers, w)
	for _, shID := range dataShards {
		sub.ready[shID] = true
		sub.signals[shID]++
	}
	sub.wake()
	return nil
}

// subscription is a Consumer, Queue, or Schedule with workers, bound to one
// qualified name and tenant (or every tenant when tenant is zero). Its
// dispatcher asks the shards for deliveries while the workers have credits.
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
	// of every tenant.
	tenant tenant.Key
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

func (sub *subscription) key() subKey {
	return subKey{schema: sub.schema, object: sub.object, tenant: sub.tenant}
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
	shards, err := s.eventShards(tn, t.kind == catalog.KindSchedule)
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
	if err := s.attach(w, t.id, t.stream, t.kind, t.schemaName, t.objectName, t.qualified, tn, t.maxDeliver); err != nil {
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
	out := eventTarget{kind: target.Kind, id: target.ID, stream: target.ID, schemaName: schema, objectName: object, qualified: qualified, version: v.CatalogVersion()}
	switch d := d.(type) {
	case *catalog.Consumer:
		st, ok, err := get.Descriptor(d.Stream)
		if err != nil {
			return eventTarget{}, err
		}
		if s, isStream := st.(*catalog.Stream); ok && isStream && found {
			out.stream, out.schema, out.maxDeliver = d.Stream, &s.Schema, d.MaxDeliver
			return out, nil
		}
	case *catalog.Queue:
		if found {
			out.schema, out.maxDeliver = &d.Schema, d.MaxDeliver
			return out, nil
		}
	case *catalog.Stream:
		if found {
			out.schema = &d.Schema
			return out, nil
		}
	case *catalog.Schedule:
		if found {
			out.schema, out.maxDeliver = d.Events(), d.MaxDeliver
			return out, nil
		}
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
	return sub.s.eventShards(sub.tenant, sub.kind == catalog.KindSchedule)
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
	s := sub.s
	if s.diskFull() {
		return background.Next{}, nil
	}
	shards, err := sub.shards()
	if err != nil {
		return background.Next{}, fmt.Errorf("find the shard of the tenant of a worker of the consumer %s: %w", sub.name, err)
	}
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
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			return background.Next{}, fmt.Errorf("deliver the events of the consumer %s on shard %q: %w", sub.name, shID, err)
		}
		if de.Reason() == reasons.DiskFull {
			// Keep sub.ready[shID] true so WakeAll resumes delivery on recovery.
			return background.Next{}, nil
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
		op.Tenant = keyspace.ForTenant(sub.tenant.TypeID(), id)
	}
	ans, err := sub.s.shards.Commit(ctx, shardID, op, keyspace.NoTenant(), commitrequest.DiskFullRejectClient)
	if err != nil {
		return false, err
	}
	if len(ans.Deliveries) == 0 {
		return ans.More, nil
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

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
