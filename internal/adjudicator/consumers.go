package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// ConsumerStart is where a Consumer of a Stream starts to take the events.
type ConsumerStart uint8

// The places where a Consumer starts.
const (
	// ConsumerStartLatest takes the events that become visible after the
	// Consumer is on the shard.
	ConsumerStartLatest ConsumerStart = iota + 1
	// ConsumerStartEarliest takes every event that the Stream keeps.
	ConsumerStartEarliest
	// ConsumerStartTime takes the events whose visible_at is at
	// Consumer.StartAtMicros or after it.
	ConsumerStartTime
)

// Consumer is a Consumer as the Adjudicator decides its deliveries: its
// Stream, where it starts, and its settings. A setting that the Consumer
// does not have has its Has field false.
//
// A Queue is a Consumer too: its one competing delivery state, with the
// object ID of the Queue as the ID of the Consumer and of its Stream. So is
// a Schedule, a Queue of ticks whose Limits say IsSchedule, with the
// automatic firing of Firing.
type Consumer struct {
	ID     ids.ObjectID
	Stream logentry.StreamID
	// TenantType is the tenant type of the events of the Stream, or
	// ids.NoTenantType for a Stream without TENANT KEY.
	TenantType ids.TenantTypeID
	Start      ConsumerStart
	// StartAtMicros is the time of ConsumerStartTime, in microseconds since
	// the Unix epoch, and StartTakesLater records whether it was at or before
	// the commit time of CREATE CONSUMER.
	StartAtMicros   ids.EpochMicros
	StartTakesLater bool
	// IsQueue says that the Consumer is a Queue: the events of its Stream
	// wait for its deliveries when they become visible, and leave the Queue
	// when they are settled or move to its DLQ. Name is the name of the
	// Queue with its namespace, and Limits its size limits.
	IsQueue bool
	Name    dberr.Ident
	Limits  commitrequest.StreamLimits
	// MaxInflightPerTenant is the most events in process of one tenant, and
	// MaxInflight the most of the events with no tenant: the
	// max_delivering_per_tenant of a Consumer of a Stream with TENANT KEY, and
	// the max_delivering of a Consumer of a Stream without it. A Consumer whose
	// events have no such bound has 0 there.
	MaxInflightPerTenant uint64
	MaxInflight          uint64
	AckWaitMicros        ids.DurationMicros
	MaxDeliver           uint64
	MaxDefer             uint64
	RetryDelayMinMicros  ids.DurationMicros
	RetryDelayMaxMicros  ids.DurationMicros
	// DeadLetterMaxAge is the dead_letter_max_age of the DLQ, and
	// DeadLetterMaxSize the most bytes that the DLQ holds on the shard. A
	// limit that the DLQ does not have holds no value.
	DeadLetterMaxAge  opt.Val[ids.DurationMicros]
	DeadLetterMaxSize opt.Val[uint64]
	// DeadLetterMaxSizePerTenant is the most bytes that the DLQ holds for
	// one tenant, as DeadLetterMaxSize counts them for the shard.
	DeadLetterMaxSizePerTenant opt.Val[uint64]
	// CompletedMaxAgeMicros is how long completed_events() keeps a terminal
	// record; 0 disables writing new 0x02 records and drains existing ones in
	// ConsumerExpire. CompletedMaxSizeBytes is the most 0x02 key+value bytes
	// kept on one shard.
	CompletedMaxAgeMicros ids.DurationMicros
	CompletedMaxSizeBytes uint64
	// Paused is true while PAUSE holds the deliveries of the Consumer: a
	// decision of the deliveries makes none, and still expires the
	// deliveries whose ack_wait passed. Every other operation of the
	// Consumer takes effect as when it is not paused.
	Paused bool
	// Firing is the automatic firing of a Schedule. PAUSE SCHEDULE pauses
	// the firing alone, so the Consumer of a Schedule is never Paused.
	Firing ScheduleFiring
}

// ConsumerSet is the Consumers of the Streams of the shard, as one catalog
// version has them. Its methods are safe for concurrent use, and give the
// same answers for the whole life of the set.
type ConsumerSet interface {
	// Catalog returns the catalog version of the set.
	Catalog() logentry.LSN
	// Stream returns the Consumers of the Stream id in increasing order of
	// their IDs. found is false when the catalog has no such Stream. The
	// Stream of a Queue has the Queue as its one Consumer.
	Stream(id logentry.StreamID) (consumers []ids.ObjectID, found bool)
	// Consumer returns the Consumer id. found is false when the catalog has
	// no such Consumer.
	Consumer(id ids.ObjectID) (c Consumer, found bool)
	// OfTenantType returns the Consumers whose events have the tenant type
	// typeID, in increasing order of their IDs.
	OfTenantType(typeID ids.TenantTypeID) []ids.ObjectID
	// OutboxPaused reports whether PAUSE OUTBOX paused the delivery of the
	// events of EMIT ASYNC INTO at the catalog version of the set.
	OutboxPaused() bool
	// BackgroundPaused reports whether PAUSE BACKGROUND or --quiesce paused
	// the autonomous background work of the instance at the catalog version of
	// the set.
	BackgroundPaused() bool
	// ScheduleResumeMicros returns the commit time of the last RESUME
	// BACKGROUND that cleared BackgroundPaused, if any.
	ScheduleResumeMicros() opt.Val[ids.EpochMicros]
}

// noConsumers is the set of a shard with no source of Consumers.
type noConsumers struct{ catalog logentry.LSN }

func (n noConsumers) Catalog() logentry.LSN                         { return n.catalog }
func (noConsumers) Stream(logentry.StreamID) ([]ids.ObjectID, bool) { return nil, false }
func (noConsumers) Consumer(ids.ObjectID) (Consumer, bool)          { return Consumer{}, false }
func (noConsumers) OfTenantType(ids.TenantTypeID) []ids.ObjectID    { return nil }
func (noConsumers) OutboxPaused() bool                              { return false }
func (noConsumers) BackgroundPaused() bool                          { return false }
func (noConsumers) ScheduleResumeMicros() opt.Val[ids.EpochMicros] {
	return opt.None[ids.EpochMicros]()
}

// inflightCap returns the most events in process of the tenant tenant of c:
// MaxInflightPerTenant for a tenant, and MaxInflight for the events with no
// tenant, with no bound for 0.
func (c Consumer) inflightCap(tenant keyspace.Tenant) uint64 {
	n := c.MaxInflight
	if tenant.HasTenant() {
		n = c.MaxInflightPerTenant
	}
	if n == 0 {
		return math.MaxUint64
	}
	return n
}

// queueOf returns the Queue whose Stream is stream, when the set has one.
func queueOf(set ConsumerSet, stream logentry.StreamID) (Consumer, bool) {
	c, found := set.Consumer(stream)
	return c, found && c.IsQueue && c.Stream == stream
}

// ConsumerSource returns the ConsumerSet of the catalog version catalog. When
// an immutable ConsumerSet for that catalog version is already available, it
// may return it without waiting; otherwise it waits until the state of the
// shard has that catalog version.
type ConsumerSource func(ctx context.Context, catalog logentry.LSN) (ConsumerSet, error)

// ConsumerState is what the Adjudicator knows in memory of the deliveries
// of a Consumer on the shard. The times at which the events that wait for a
// redelivery or are deferred become due are in the state of the shard, in
// the keys of keyspace.ConsumerWaitDueSpan.
type ConsumerState struct {
	// Loaded is true when the Adjudicator holds the deadlines of all the
	// deliveries of the Consumer.
	Loaded bool
	// Due is true when a delivery expired, and NextDue.Mono is the earliest
	// deadline of a delivery after the current monotonic reading, which holds
	// no value when no delivery has one.
	Due     bool
	NextDue commitrequest.NextDue
}

// ConsumerState returns what the Adjudicator knows of the deliveries of the
// Consumer id at the current monotonic reading.
func (a *Adjudicator) ConsumerState(ctx context.Context, id ids.ObjectID) (ConsumerState, error) {
	if err := a.lockRead(ctx); err != nil {
		return ConsumerState{}, err
	}
	defer a.unlock()
	cs := &a.streams.cons
	s, ok := cs.scheds[id]
	if !ok {
		return ConsumerState{}, nil
	}
	mono := a.clock.MonoNow()
	cs.classify(s, mono)
	st := ConsumerState{Loaded: s.loaded, Due: len(s.expired) > 0}
	if next, ok := s.nextDue(); ok {
		st.NextDue.Mono = opt.Some(next)
	}
	return st, nil
}

// consumerDecider holds the per-run Consumer state map and shared KV/record
// primitives used by the focused Consumer domain units.
//
//exhaustruct:enforce
type consumerDecider struct {
	kv        *kvstage.Stage
	cons      *consumers
	stamp     ids.Stamp
	now       ids.EpochMicros
	deletable ids.EpochMicros
	// monoCheck is sampled before now (W) for classify; monoStart is sampled
	// after now (W) for new or restarted delivery timers.
	monoCheck    clock.Mono
	monoStart    clock.Mono
	set          ConsumerSet
	str          streamHooks
	sch          scheduleHooks
	leave        func(DeadlineKind, ids.EpochMicros)
	leaveSizeDue func(ids.EpochMicros)
	leaveMono    func(clock.Mono)
	setMore      func(bool)
	fence        *runFenceState
	consMap      map[ids.ObjectID]*runConsumer
	consList     []*runConsumer
	scanned      int
}

// runTenantChanges holds the tenant lifecycle flags and delivery timer updates
// recorded for one Consumer during a run.
//
//exhaustruct:enforce
type runTenantChanges struct {
	touched   map[string]bool
	truncated map[string]bool
	forgotten map[string]bool
	timers    []timerOp
}

// runDeliveryState holds per-run delivery scheduling, scan cursor, and
// loader-walk state for one Consumer.
//
//exhaustruct:enforce
type runDeliveryState struct {
	waitDue  *kvcache.Window
	notify   bool
	skips    map[string][]byte
	released map[string]bool
	inserted map[string][]byte
	plan     *ringPlan
	walk     *walkResult
}

// runDLQState holds per-run DLQ age index and per-tenant quota walk state for
// one Consumer.
//
//exhaustruct:enforce
type runDLQState struct {
	age    *kvcache.Window
	walk   opt.Val[dlqWalkUpdate]
	rewind []byte
}

// backfillUpdate carries the next key of a Consumer backfill walk recorded by
// a run, or nil when the walk finished.
//
//exhaustruct:enforce
type backfillUpdate struct {
	next []byte
}

// dlqWalkUpdate carries the next key and limit of a per-tenant DLQ quota walk
// recorded by a run.
//
//exhaustruct:enforce
type dlqWalkUpdate struct {
	next  []byte
	limit uint64
}

// runConsumer is the state of a Consumer as a run changes it.
type runConsumer struct {
	id                   ids.ObjectID
	def                  Consumer
	sched                *consumerSched
	meta                 consumerkey.ConsumerShardMeta
	metaHas              bool
	tenants              []*runCTenant
	byPart               map[string]*runCTenant
	changes              runTenantChanges
	delivery             runDeliveryState
	dlq                  runDLQState
	backfill             opt.Val[backfillUpdate]
	counts               ConsumerCounts
	completedRecorded    int
	completedEvictedSize int
	completedEvictedAge  int
}

// runCTenant is the state of a Consumer for one tenant as a run changes it.
type runCTenant struct {
	tenant   keyspace.Tenant
	part     []byte
	keys     consumerkey.ConsumerTenantKeys
	statsKey []byte
	stats    consumerkey.ConsumerTenantStats
	has      bool
	// windows are the ranges of the state of the tenant, by window kind. A
	// decision reads few of them for most tenants that it touches, so each
	// is made when the run first uses it (window), and nil before.
	windows [numWindowKinds]*kvcache.Window
	// scans are the windows of a range from the cursor of a scan, when the
	// window of the first keys of the range does not hold it, by window
	// kind.
	scans [numWindowKinds]*kvcache.Window
	// lockReads counts successful ordering-key lock reads for this tenant in
	// the current decision attempt.
	lockReads int
}

// timerOp is a sealed change to the in-memory deadline timers of a Consumer.
type timerOp interface {
	apply(cs *consumers, s *consumerSched)
}

// timerSet installs or replaces the timer of a delivery.
type timerSet struct{ t *timer }

func (op timerSet) apply(cs *consumers, s *consumerSched) { cs.addTimer(s, op.t) }

// timerMove updates the band of an existing delivery timer without changing
// its deadline, and creates no timer when the start-of-term walk has not
// loaded the delivery yet.
type timerMove struct {
	id   [16]byte
	part string
	band consumerkey.ConsumerBand
}

func (op timerMove) apply(_ *consumers, s *consumerSched) {
	if tm := s.timers[op.id]; tm != nil {
		tm.band = op.band
	}
}

// timerRemove removes a delivery timer only if it still belongs to band, so
// removing the old in-Stream record after a timerMove keeps the moved timer.
type timerRemove struct {
	id   [16]byte
	band consumerkey.ConsumerBand
}

func (op timerRemove) apply(cs *consumers, s *consumerSched) {
	if tm := s.timers[op.id]; tm != nil && tm.band == op.band {
		cs.removeTimer(s, op.id)
	}
}

// timerRemoveTenant removes every delivery timer of part, restricted to band
// when it holds a value.
type timerRemoveTenant struct {
	part string
	band opt.Val[consumerkey.ConsumerBand]
}

func (op timerRemoveTenant) apply(cs *consumers, s *consumerSched) {
	cs.removeTenantTimers(s, op.part, op.band)
}

// activeTimerAction specifies how putActive updates the in-memory delivery timer.
type activeTimerAction uint8

const (
	// activeTimerRemove removes the delivery timer when an event leaves
	// StateDelivering.
	activeTimerRemove activeTimerAction = iota
	// activeTimerStart installs or replaces the delivery timer from r.monoStart.
	activeTimerStart
	// activeTimerMove updates the band of an existing delivery timer when
	// migrating a record into BandOutOfStream with old == nil.
	activeTimerMove
)

// consumerOf returns the Consumer id of the Stream stream in the run, with
// its state on the shard. The returned kvstage.Step[bool] is false when the set has
// no such Consumer.
func (r *consumerDecider) consumerOf(id ids.ObjectID, stream logentry.StreamID) (*runConsumer, kvstage.Step[bool]) {
	if c, found := r.consMap[id]; found {
		return c, kvstage.Ready(true)
	}
	def, found := r.set.Consumer(id)
	if !found || def.Stream != stream {
		return nil, kvstage.Ready(false)
	}
	if _, found := r.set.Stream(stream); !found {
		return nil, kvstage.Ready(false)
	}
	val, ab, ok := r.kv.Lookup(consumerkey.ConsumerShardMetaKey(id)).Unwrap()
	if !ok {
		return nil, ab.Into[bool]()
	}
	c := &runConsumer{
		id: id, def: def, sched: r.cons.sched(id),
		byPart: map[string]*runCTenant{},
		changes: runTenantChanges{
			touched:   map[string]bool{},
			truncated: map[string]bool{},
			forgotten: map[string]bool{},
			timers:    nil,
		},
		delivery: runDeliveryState{
			waitDue:  kvcache.NewWindow(consumerkey.ConsumerWaitDueSpan(id)),
			notify:   false,
			skips:    map[string][]byte{},
			released: map[string]bool{},
			inserted: map[string][]byte{},
			plan:     nil,
			walk:     nil,
		},
		dlq: runDLQState{
			age:    kvcache.NewWindow(consumerkey.ConsumerDLQAgeSpan(id)),
			walk:   opt.None[dlqWalkUpdate](),
			rewind: nil,
		},
	}
	if v, found := val.Get(); found {
		m, err := consumerkey.DecodeConsumerShardMeta(v)
		if err != nil {
			return nil, kvstage.Fault[bool](fmt.Errorf("consumer %d: %w", id, err))
		}
		c.meta, c.metaHas = m, true
	}
	r.consMap[id] = c
	r.consList = append(r.consList, c)
	return c, kvstage.Ready(true)
}

// ctenant returns the state of c for the tenant, with its counts.
func (r *consumerDecider) ctenant(c *runConsumer, tenant keyspace.Tenant) kvstage.Step[*runCTenant] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return kvstage.Fault[*runCTenant](err)
	}
	if t, found := c.byPart[string(part)]; found {
		return kvstage.Ready(t)
	}
	keys, err := consumerkey.NewConsumerTenantKeys(c.id, tenant)
	if err != nil {
		return kvstage.Fault[*runCTenant](err)
	}
	t := &runCTenant{tenant: tenant, part: part, keys: keys, statsKey: keys.StatsKey()}
	val, ab, ok := r.kv.Lookup(t.statsKey).Unwrap()
	if !ok {
		return ab.Into[*runCTenant]()
	}
	if v, found := val.Get(); found {
		st, err := consumerkey.DecodeConsumerTenantStats(v)
		if err != nil {
			return kvstage.Fault[*runCTenant](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		t.stats, t.has = st, true
	}
	c.byPart[string(part)] = t
	c.tenants = append(c.tenants, t)
	return kvstage.Ready(t)
}

// The kinds of the windows of the state of a Consumer for a tenant: for each
// band, its events that wait for a delivery, its events in process, its
// events that are not settled by sequence number, and its events in process
// in each state by the time of their next change; and the DLQ with the
// positions that it holds, and the positions that the band out of the
// Stream holds.
const (
	pendingWindow   = 0
	activeWindow    = 2
	unsettledWindow = 4
	stateWindow     = 6
	dlqWindow       = 12
	dlqHeldWindow   = 13
	outHeldWindow   = 14
	numWindowKinds  = 15
)

// waitingStates are the states of the events that wait for their next
// delivery.
var waitingStates = [...]consumerkey.ConsumerDeliveryState{consumerkey.StateRetryWaiting, consumerkey.StateDeferred}

// bands are the two bands of the events of a Consumer that are not settled.
var bands = [...]consumerkey.ConsumerBand{consumerkey.BandInStream, consumerkey.BandOutOfStream}

// stateKind returns the kind of the window of the events of the band b in
// the state state.
func stateKind(b consumerkey.ConsumerBand, state consumerkey.ConsumerDeliveryState) int {
	return stateWindow + 3*int(b) + int(state) - 1
}

// window returns the range of the kind k of t, and makes it when the run
// did not use it before.
func (t *runCTenant) window(k int) *kvcache.Window {
	if w := t.windows[k]; w != nil {
		return w
	}
	var span keyspace.Span
	switch {
	case k < activeWindow:
		span = t.keys.PendingSpan(consumerkey.ConsumerBand(k - pendingWindow))
	case k < unsettledWindow:
		span = t.keys.ActiveSpan(consumerkey.ConsumerBand(k - activeWindow))
	case k < stateWindow:
		span = t.keys.BySeqSpan(consumerkey.ConsumerBand(k - unsettledWindow))
	case k < dlqWindow:
		b, state := consumerkey.ConsumerBand((k-stateWindow)/3), consumerkey.ConsumerDeliveryState((k-stateWindow)%3+1)
		span = t.keys.StateDueSpan(b)
		span = keyspace.Span{Start: append(bytes.Clone(span.Start), byte(state)), End: append(bytes.Clone(span.Start), byte(state)+1)}
	case k == dlqWindow:
		span = t.keys.DLQSpan()
	case k == dlqHeldWindow:
		span, _ = t.keys.HeldPosSpan(consumerkey.HeldByDLQ)
	default:
		span, _ = t.keys.HeldPosSpan(consumerkey.HeldByOutOfStream)
	}
	w := kvcache.NewWindow(span)
	t.windows[k] = w
	return w
}

func (t *runCTenant) pending(b consumerkey.ConsumerBand) *kvcache.Window {
	return t.window(pendingWindow + int(b))
}
func (t *runCTenant) active(b consumerkey.ConsumerBand) *kvcache.Window {
	return t.window(activeWindow + int(b))
}
func (t *runCTenant) unsettled(b consumerkey.ConsumerBand) *kvcache.Window {
	return t.window(unsettledWindow + int(b))
}
func (t *runCTenant) state(b consumerkey.ConsumerBand, s consumerkey.ConsumerDeliveryState) *kvcache.Window {
	return t.window(stateKind(b, s))
}
func (t *runCTenant) dlq() *kvcache.Window     { return t.window(dlqWindow) }
func (t *runCTenant) dlqHeld() *kvcache.Window { return t.window(dlqHeldWindow) }
func (t *runCTenant) outHeld() *kvcache.Window { return t.window(outHeldWindow) }

// truncateBand forgets the windows of the band b of t, whose keys the run
// deleted.
func (t *runCTenant) truncateBand(b consumerkey.ConsumerBand) {
	kinds := []int{pendingWindow + int(b), activeWindow + int(b), unsettledWindow + int(b)}
	for _, s := range []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred} {
		kinds = append(kinds, stateKind(b, s))
	}
	for _, k := range kinds {
		t.window(k).Truncate()
		t.scans[k] = nil
	}
}

// putMeta writes the state of c on the shard.
func (r *consumerDecider) putMeta(c *runConsumer) {
	c.metaHas = true
	r.kv.PutConflict(consumerkey.ConsumerShardMetaKey(c.id), consumerkey.EncodeConsumerShardMeta(c.meta), false)
}

// putCStats writes the counts of t, a tenant of c, or deletes them when t
// has no state left. The counts of a tenant that had a SEEK stay: they
// keep the number of its SEEKs, which the receipts name, and its place. So
// do the counts that still hold the bytes of an event that came back from
// the DLQ, which its settlement takes out after it deletes the event.
func (r *consumerDecider) putCStats(c *runConsumer, t *runCTenant) {
	c.changes.touched[string(t.part)] = true
	st := t.stats
	if st.PendingCount() == 0 && st.InProcess() == 0 && st.DLQCount == 0 && st.HeldCount == 0 && st.SeekEpoch == 0 && st.InStreamRedrivenBytes == 0 {
		t.has, t.stats = false, consumerkey.ConsumerTenantStats{}
		r.kv.DelConflict(t.statsKey)
		return
	}
	t.has = true
	r.kv.PutConflict(t.statsKey, consumerkey.EncodeConsumerTenantStats(st), false)
}

// ensureMeta writes the state of c on the shard when it has none: the place
// where it starts, and whether it still takes the events from before. A
// Queue takes every event of its Stream, which it has from its creation.
func (r *consumerDecider) ensureMeta(c *runConsumer) {
	if c.metaHas {
		return
	}
	m := consumerkey.ConsumerShardMeta{}
	switch {
	case c.def.IsQueue:
		m.StartVisibleAt, m.BackfillDone = math.MinInt64, true
	case c.def.Start == ConsumerStartLatest:
		m.StartVisibleAt, m.LatestMode, m.BackfillDone = r.now, true, true
	case c.def.Start == ConsumerStartTime:
		m.StartVisibleAt, m.LatestMode = c.def.StartAtMicros, c.def.StartTakesLater
	default:
		m.StartVisibleAt = math.MinInt64
	}
	c.meta = m
	r.putMeta(c)
}

// consumerEvent returns what the state of a Consumer keeps of the visible
// event of the key by place key with the value v.
func consumerEvent(key []byte, v streamkey.StreamByVisibleAtValue) (consumerkey.ConsumerEvent, error) {
	_, _, stamp, visibleAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(key)
	if err != nil {
		return consumerkey.ConsumerEvent{}, err
	}
	return consumerkey.ConsumerEvent{
		StreamEventRef: v.StreamEventRef, Seq: seq, Stamp: stamp, EmittedAt: v.EmittedAt, VisibleAt: visibleAt,
		OrderingKey: v.OrderingKey,
	}, nil
}

// notePlace records in the counts st that an event of the tenant got the
// place pos.
func notePlace(st *consumerkey.ConsumerTenantStats, pos consumerkey.ConsumerQueuePos) {
	switch {
	case pos.Stamp > st.LastQueuedStamp:
		st.LastQueuedStamp, st.NextEnqueueSeq = pos.Stamp, pos.EnqueueSeq+1
	case pos.Stamp == st.LastQueuedStamp && pos.EnqueueSeq >= st.NextEnqueueSeq:
		st.NextEnqueueSeq = pos.EnqueueSeq + 1
	}
}

// addPending makes the event ev of t, a tenant of c, that became visible
// wait for a delivery in the band in the Stream, at its place by visible_at
// and seq.
func (r *consumerDecider) addPending(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	pos := consumerkey.VisibleQueuePos(ev)
	notePlace(&t.stats, pos)
	return r.queue(c, t, consumerkey.BandInStream, id, pos, consumerkey.ConsumerPending{Event: ev})
}

// queue makes the event id of t, a tenant of c, with the record p wait for
// a delivery in the band b at the place pos.
func (r *consumerDecider) queue(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, pos consumerkey.ConsumerQueuePos, p consumerkey.ConsumerPending) kvstage.Step[struct{}] {
	key, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, b, pos, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	value := consumerkey.EncodeConsumerPending(p)
	r.kv.PutConflict(key, value, false)
	t.pending(b).Insert(key, value)
	if err := r.putUnsettled(c, t, b, id, p.Event, pos); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	r.noteInserted(c, t, key)
	c.unparkInPlan(string(t.part))
	n := t.stats.Band(b)
	if n.PendingCount == 0 || pos.Stamp < n.OldestPendingStamp || (pos.Stamp == n.OldestPendingStamp && pos.QueuedAt < n.OldestPendingAt) {
		n.OldestPendingStamp, n.OldestPendingAt = pos.Stamp, pos.QueuedAt
	}
	n.PendingCount++
	r.putCStats(c, t)
	c.delivery.notify = true
	return kvstage.Ready(struct{}{})
}

// noteInserted records that the run added the key key of an event of t, a
// tenant of c, that waits for a delivery in either band, so that the scan
// of the tenant starts again before it when its cursor is after it.
func (r *consumerDecider) noteInserted(c *runConsumer, t *runCTenant, key []byte) {
	part := string(t.part)
	at := t.atBand(consumerkey.BandInStream, key)
	if low, ok := c.delivery.inserted[part]; !ok || bytes.Compare(at, low) < 0 {
		c.delivery.inserted[part] = at
	}
	if skip, ok := c.delivery.skips[part]; ok && len(skip) > 0 && bytes.Compare(at, skip) < 0 {
		c.delivery.skips[part] = nil
	}
}

// putUnsettled writes the keys of the event ev of t, a tenant of c, with the
// event ID id and the place pos, among the events of the band b that are not
// settled: by sequence number, and by ordering key when it has one.
// AckWaitMicros is stored only on the by-state key written by putActive.
func (r *consumerDecider) putUnsettled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, ev consumerkey.ConsumerEvent, pos consumerkey.ConsumerQueuePos) error {
	key, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, b, ev.Seq)
	if err != nil {
		return err
	}
	value := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: ev.Pos, Place: pos})
	r.kv.PutConflict(key, value, false)
	t.unsettled(b).Insert(key, value)
	if orderingKey, ok := ev.OrderingKey.Get(); ok {
		ord, err := consumerkey.ConsumerUnsettledByOrdKey(c.id, t.tenant, b, orderingKey, ev.Seq)
		if err != nil {
			return err
		}
		r.kv.PutConflict(ord, streamkey.EncodeStreamEventIDValue(id), false)
	}
	return nil
}

// dropUnsettled deletes the keys that putUnsettled wrote for the event ev.
func (r *consumerDecider) dropUnsettled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, ev consumerkey.ConsumerEvent) error {
	key, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, b, ev.Seq)
	if err != nil {
		return err
	}
	r.kv.DelConflict(key)
	t.unsettled(b).Remove(key)
	if orderingKey, ok := ev.OrderingKey.Get(); ok {
		ord, err := consumerkey.ConsumerUnsettledByOrdKey(c.id, t.tenant, b, orderingKey, ev.Seq)
		if err != nil {
			return err
		}
		r.kv.DelConflict(ord)
	}
	return nil
}

// removePending deletes the key key of an event ev of t, a tenant of c,
// that waits for a delivery in the band b at (stamp, queuedAt). The event
// stays among the events that are not settled when keep is true.
func (r *consumerDecider) removePending(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, key []byte, stamp ids.Stamp, queuedAt ids.EpochMicros, ev consumerkey.ConsumerEvent, keep bool) kvstage.Step[struct{}] {
	n := t.stats.Band(b)
	if n.PendingCount == 0 {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d deletes an event that waits for a delivery of a tenant with none", c.id))
	}
	r.kv.DelConflict(key)
	t.pending(b).Remove(key)
	if !keep {
		if err := r.dropUnsettled(c, t, b, ev); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	n.PendingCount--
	if n.PendingCount == 0 {
		n.OldestPendingStamp, n.OldestPendingAt = 0, 0
	} else if stamp == n.OldestPendingStamp && queuedAt == n.OldestPendingAt {
		fkv, ab, ok := r.kv.First(t.pending(b)).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events that wait for a delivery and no such key", c.id, n.PendingCount))
		}
		_, _, _, pos, _, err := consumerkey.DecodeConsumerPendingKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		n.OldestPendingStamp, n.OldestPendingAt = pos.Stamp, pos.QueuedAt
	}
	r.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// activeOf returns the record of the event id of t, a tenant of c, in
// process, with its band. The returned kvstage.Step[bool] is false when it has none.
func (r *consumerDecider) activeOf(c *runConsumer, t *runCTenant, id [16]byte) (consumerkey.ConsumerInflight, consumerkey.ConsumerBand, kvstage.Step[bool]) {
	var zero consumerkey.ConsumerInflight
	for _, b := range bands {
		fv, ab, ok := r.activeIn(c, t, b, id).Unwrap()
		if !ok {
			return zero, 0, ab.Into[bool]()
		}
		if f, found := fv.Get(); found {
			return f, b, kvstage.Ready(true)
		}
	}
	return zero, 0, kvstage.Ready(false)
}

// activeIn returns the record of the event id of t, a tenant of c, in
// process in the band b.
func (r *consumerDecider) activeIn(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte) kvstage.Step[opt.Val[consumerkey.ConsumerInflight]] {
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return kvstage.Fault[opt.Val[consumerkey.ConsumerInflight]](err)
	}
	val, ab, ok := r.kv.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[opt.Val[consumerkey.ConsumerInflight]]()
	}
	v, found := val.Get()
	if !found {
		return kvstage.Ready(opt.None[consumerkey.ConsumerInflight]())
	}
	f, err := consumerkey.DecodeConsumerInflight(v)
	if err != nil {
		return kvstage.Fault[opt.Val[consumerkey.ConsumerInflight]](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	return kvstage.Ready(opt.Some(f))
}

// waiting reports whether the event of f waits for its next delivery.
func waiting(f consumerkey.ConsumerInflight) bool { return !f.Delivering() }

// putActive writes the record f of the event id of t, a tenant of c, in
// process in the band b, in place of the record old, or as a new record
// when old is nil, with its key by state, and counts it. It writes the
// counts of t when they changed. timerAction selects how the in-memory
// delivery timer is updated (remove, start from r.monoStart, or move to band b).
func (r *consumerDecider) putActive(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight, old *consumerkey.ConsumerInflight, timerAction activeTimerAction) kvstage.Step[struct{}] {
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	before := t.stats
	wasWaiting := t.stats.Waiting() > 0
	moved := old == nil || old.State != f.State || old.DueAt != f.DueAt
	if old != nil && moved {
		oldKey, err := consumerkey.ConsumerStateDueKey(c.id, t.tenant, b, old.State, old.DueAt, old.Event.Seq)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		r.kv.DelConflict(oldKey)
		t.state(b, old.State).Remove(oldKey)
	}
	if moved {
		newKey, err := consumerkey.ConsumerStateDueKey(c.id, t.tenant, b, f.State, f.DueAt, f.Event.Seq)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		var ackWait opt.Val[ids.DurationMicros]
		if f.Delivering() {
			ackWait = opt.Some(f.AckWaitMicros)
		}
		ref := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: f.Event.Pos, Place: f.Place, AckWaitMicros: ackWait})
		r.kv.PutConflict(newKey, ref, false)
		t.state(b, f.State).Insert(newKey, ref)
	}
	value := consumerkey.EncodeConsumerInflight(f)
	r.kv.PutConflict(key, value, false)
	if old != nil {
		t.active(b).Remove(key)
	}
	t.active(b).Insert(key, value)
	n := t.stats.Band(b)
	switch {
	case old == nil:
		n.Add(f.State, 1)
		c.meta.ShardInProcessCount++
		if f.Delivering() {
			c.meta.ShardDeliveringCount++
		}
		r.putMeta(c)
	case old.State != f.State:
		n.Add(old.State, -1)
		n.Add(f.State, 1)
		if old.Delivering() {
			c.meta.ShardDeliveringCount--
		}
		if f.Delivering() {
			c.meta.ShardDeliveringCount++
		}
		r.putMeta(c)
	}
	var removedAt *ids.EpochMicros
	if old != nil && waiting(*old) && moved {
		removedAt = &old.DueAt
	}
	var addedAt *ids.EpochMicros
	if waiting(f) && moved {
		addedAt = &f.DueAt
	}
	if _, ab, ok := r.syncWait(c, t, wasWaiting, removedAt, addedAt).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if t.stats != before {
		r.putCStats(c, t)
	}
	switch timerAction {
	case activeTimerStart:
		if !f.Delivering() {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d starts a timer for a non-delivering event in state %d", c.id, f.State))
		}
		d, ok := f.AckWaitMicros.Duration()
		if !ok || d <= 0 {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a delivery with invalid ack_wait %d", c.id, f.AckWaitMicros))
		}
		due := r.monoStart.Add(d)
		r.leaveMono(due)
		c.changes.timers = append(c.changes.timers, timerSet{t: &timer{id: id, part: string(t.part), band: b, due: due, seq: f.Event.Seq, index: -1}})
	case activeTimerMove:
		if old != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d moves a delivery timer while replacing an existing record", c.id))
		}
		if f.Delivering() {
			c.changes.timers = append(c.changes.timers, timerMove{id: id, part: string(t.part), band: b})
		}
	case activeTimerRemove:
		if f.Delivering() {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d removes a timer for a delivering event", c.id))
		}
		if old != nil && old.Delivering() {
			c.changes.timers = append(c.changes.timers, timerRemove{id: id, band: b})
		}
	}
	if waiting(f) && moved && f.DueAt > r.now {
		r.leave(DeadlineRedelivery, f.DueAt)
	}
	if waiting(f) && f.DueAt <= r.now {
		c.unparkInPlan(string(t.part))
	}
	c.changes.touched[string(t.part)] = true
	return kvstage.Ready(struct{}{})
}

// removeActive deletes the record f of the event id of t, a tenant of c, in
// process in the band b: its key by state, the ordering key that it holds,
// and its keys among the events that are not settled.
func (r *consumerDecider) removeActive(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	n := t.stats.Band(b)
	if n.Of(f.State) == 0 || c.meta.ShardInProcessCount == 0 || (f.Delivering() && c.meta.ShardDeliveringCount == 0) {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d deletes an event in process, and its counts hold none", c.id))
	}
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	stateKey, err := consumerkey.ConsumerStateDueKey(c.id, t.tenant, b, f.State, f.DueAt, f.Event.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if _, ab, ok := r.releaseKey(c, t, b, id, f.Event).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	wasWaiting := t.stats.Waiting() > 0
	r.kv.DelConflict(key)
	r.kv.DelConflict(stateKey)
	t.active(b).Remove(key)
	t.state(b, f.State).Remove(stateKey)
	if err := r.dropUnsettled(c, t, b, f.Event); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	n.Add(f.State, -1)
	c.meta.ShardInProcessCount--
	if f.Delivering() {
		c.meta.ShardDeliveringCount--
		c.changes.timers = append(c.changes.timers, timerRemove{id: id, band: b})
	}
	var removedAt *ids.EpochMicros
	if waiting(f) {
		removedAt = &f.DueAt
	}
	if _, ab, ok := r.syncWait(c, t, wasWaiting, removedAt, nil).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	r.putMeta(c)
	r.putCStats(c, t)
	c.unparkInPlan(string(t.part))
	c.delivery.notify = true
	return kvstage.Ready(struct{}{})
}

// releaseKey releases the ordering key of the event ev of t, a tenant of
// c, with the event ID id in the band b, when the event holds it.
func (r *consumerDecider) releaseKey(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	orderingKey, ok := ev.OrderingKey.Get()
	if !ok {
		return kvstage.Ready(struct{}{})
	}
	lock, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, b, orderingKey)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	val, ab, ok := r.kv.Lookup(lock).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	v, found := val.Get()
	if !found || !bytes.Equal(v, id[:]) {
		return kvstage.Ready(struct{}{})
	}
	n := t.stats.Band(b)
	if n.BlockedKeyCount == 0 {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d releases an ordering key, and its counts hold none", c.id))
	}
	r.kv.DelConflict(lock)
	n.BlockedKeyCount--
	c.delivery.released[string(t.part)] = true
	c.delivery.skips[string(t.part)] = nil
	return kvstage.Ready(struct{}{})
}

// syncWait moves the key of t, a tenant of c, among the earliest waiting
// events after a change of its waiting events: wasWaiting says that it had
// such events before the change, removedAt is the time of a waiting event
// that the change took away, and addedAt the time of one that it added.
func (r *consumerDecider) syncWait(c *runConsumer, t *runCTenant, wasWaiting bool, removedAt, addedAt *ids.EpochMicros) kvstage.Step[struct{}] {
	has := t.stats.Waiting() > 0
	var err error
	switch {
	case !has:
		err = r.moveWait(c, t, wasWaiting, false, 0)
	case !wasWaiting:
		if addedAt == nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with waiting events that no change added", c.id))
		}
		err = r.moveWait(c, t, false, true, *addedAt)
	case addedAt != nil && *addedAt < t.stats.WaitDueAt:
		err = r.moveWait(c, t, true, true, *addedAt)
	case removedAt != nil && *removedAt == t.stats.WaitDueAt:
		at, ab, ok := r.earliestWait(c, t).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		err = r.moveWait(c, t, true, true, at)
	}
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// moveWait deletes the key of t, a tenant of c, among the earliest waiting
// events, when it had one, and writes its key at the time at, when it has
// waiting events. A fenced tenant has no such key: its waiting events wait
// for the end of the fence, and the time at stays in its counts alone.
func (r *consumerDecider) moveWait(c *runConsumer, t *runCTenant, had, has bool, at ids.EpochMicros) error {
	if had && has && at == t.stats.WaitDueAt {
		return nil
	}
	if had {
		if err := r.dropWait(c, t); err != nil {
			return err
		}
	}
	t.stats.WaitDueAt = 0
	if !has {
		return nil
	}
	t.stats.WaitDueAt = at
	if r.fence.fenced(t.tenant) {
		return nil
	}
	if at > r.now {
		r.leave(DeadlineRedelivery, at)
	}
	return r.putWait(c, t)
}

// dropWait deletes the key of t, a tenant of c with waiting events, among
// the earliest waiting events.
func (r *consumerDecider) dropWait(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerWaitDueKey(c.id, t.stats.WaitDueAt, t.tenant)
	if err != nil {
		return err
	}
	r.kv.DelConflict(key)
	c.delivery.waitDue.Remove(key)
	return nil
}

// putWait writes the key of t, a tenant of c with waiting events, among the
// earliest waiting events, at the time of its earliest waiting event.
func (r *consumerDecider) putWait(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerWaitDueKey(c.id, t.stats.WaitDueAt, t.tenant)
	if err != nil {
		return err
	}
	r.kv.PutConflict(key, []byte{}, false)
	c.delivery.waitDue.Insert(key, []byte{})
	return nil
}

// earliestWait returns the earliest time at which a waiting event of t, a
// tenant of c with waiting events, is due, from its keys by state.
func (r *consumerDecider) earliestWait(c *runConsumer, t *runCTenant) kvstage.Step[ids.EpochMicros] {
	at, found := ids.EpochMicros(math.MaxInt64), false
	for _, b := range bands {
		for _, state := range waitingStates {
			if t.stats.Band(b).Of(state) == 0 {
				continue
			}
			fkv, ab, ok := r.kv.First(t.state(b, state)).Unwrap()
			if !ok {
				return ab.Into[ids.EpochMicros]()
			}
			kv, got := fkv.Get()
			if !got {
				return kvstage.Fault[ids.EpochMicros](fmt.Errorf("consumer %d has a tenant with waiting events and no key of them by state", c.id))
			}
			_, _, _, _, due, _, err := consumerkey.DecodeConsumerStateDueKey(kv.Key)
			if err != nil {
				return kvstage.Fault[ids.EpochMicros](err)
			}
			at, found = min(at, due), true
		}
	}
	if !found {
		return kvstage.Fault[ids.EpochMicros](fmt.Errorf("consumer %d has a tenant with waiting events in none of its bands", c.id))
	}
	return kvstage.Ready(at)
}

// locked reports whether an event in process of t, a tenant of c, in either
// band holds the ordering key orderingKey.
func (r *consumerDecider) locked(c *runConsumer, t *runCTenant, orderingKey string) kvstage.Step[bool] {
	var g kvstage.PreloadGather
	held := false
	for _, b := range bands {
		if t.stats.Band(b).BlockedKeyCount == 0 {
			continue
		}
		key, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, b, orderingKey)
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		v, ab, ok := kvstage.Gather(&g, r.kv.Lookup(key))
		if !ok {
			if ab.IsFault() {
				return ab.Into[bool]()
			}
			continue
		}
		held = held || v.IsSome()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[bool]()
	}
	return kvstage.Ready(held)
}

// queueLeave records that the event ev of t, a tenant of the Queue c, left
// the Queue: it was settled or moved to the DLQ. Its bytes no longer count
// in the size limits of the Queue, and its position is deleted when
// deletePos is true.
func (r *consumerDecider) queueLeave(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent, deletePos bool) kvstage.Step[struct{}] {
	if _, ab, ok := r.str.queueLeave(c.def.Stream, t.tenant, ev, deletePos).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if c.def.Limits.IsSchedule {
		return r.sch.tickLeft(c.id, ev.Seq)
	}
	return kvstage.Ready(struct{}{})
}

// opTenant returns the Consumer id of the Stream stream, with its state for
// the tenant tenant, for an operation of a transaction on its DLQ or its
// place. The request was built in the catalog of the run, where the Consumer
// is. ok is false when the run does not have what it needs, or the Consumer
// is not there, or its drop goes on (errConsumerDropping).
func (r *consumerDecider) opTenant(id ids.ObjectID, stream logentry.StreamID, tenant keyspace.Tenant) (*runConsumer, *runCTenant, kvstage.Abort, bool) {
	c, step := r.consumerOf(id, stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return nil, nil, ab, false
	}
	if !found {
		c = nil
	}
	if err := opConsumer(c, id, stream); err != nil {
		_, ab, _ := kvstage.Fault[struct{}](err).Unwrap()
		return nil, nil, ab, false
	}
	t, ab, ok := r.ctenant(c, tenant).Unwrap()
	if !ok {
		return nil, nil, ab, false
	}
	return c, t, kvstage.Abort{}, true
}

// errConsumerDropping is the failure of an operation of a transaction on
// the DLQ or the place of a Consumer whose drop a request began, and that
// request has no answer yet: the drop deletes the state of the Consumer in
// entries of their own, and lets other requests run between them. decide
// answers the request of the operation Aborted, so that it runs again once
// the drop committed, and its catalog has no Consumer, or once the drop
// ended without its entry.
var errConsumerDropping = errors.New("the drop of the consumer goes on")

// opConsumer returns the failure of an operation of a transaction on the
// DLQ or the place of the Consumer id of the Stream stream, which the run
// has as c: an error when the catalog of the request does not have the
// Consumer, errConsumerDropping when its drop goes on, and nil otherwise.
func opConsumer(c *runConsumer, id ids.ObjectID, stream logentry.StreamID) error {
	switch {
	case c == nil:
		return fmt.Errorf("an operation on the consumer %d of the stream %d, which the catalog of the request does not have", id, stream)
	case c.sched.dropFence.Active():
		return errConsumerDropping
	}
	return nil
}
