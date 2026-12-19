package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	// the Unix epoch.
	StartAtMicros ids.EpochMicros
	// IsQueue says that the Consumer is a Queue: the events of its Stream
	// wait for its deliveries when they become visible, and leave the Queue
	// when they are settled or move to its DLQ. Name is the name of the
	// Queue with its namespace, and Limits its size limits.
	IsQueue bool
	Name    string
	Limits  commitrequest.StreamLimits
	// MaxInflightPerTenant is the most events in process of one tenant, and
	// MaxInflight the most of the events with no tenant: the
	// max_inflight_per_tenant of a Consumer of a Stream with TENANT KEY, and
	// the max_inflight of a Consumer of a Stream without it. A Consumer whose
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
}

// noConsumers is the set of a shard with no source of Consumers.
type noConsumers struct{ catalog logentry.LSN }

func (n noConsumers) Catalog() logentry.LSN                         { return n.catalog }
func (noConsumers) Stream(logentry.StreamID) ([]ids.ObjectID, bool) { return nil, false }
func (noConsumers) Consumer(ids.ObjectID) (Consumer, bool)          { return Consumer{}, false }
func (noConsumers) OfTenantType(ids.TenantTypeID) []ids.ObjectID    { return nil }
func (noConsumers) OutboxPaused() bool                              { return false }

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

// ConsumerSource returns the ConsumerSet of the catalog version catalog. It
// waits until the state of the shard has that catalog version.
type ConsumerSource func(ctx context.Context, catalog logentry.LSN) (ConsumerSet, error)

// ConsumerState is what the Adjudicator knows in memory of the deliveries
// of a Consumer on the shard. The times at which the events that wait for a
// redelivery or are deferred become due are in the state of the shard, in
// the keys of keyspace.ConsumerWaitDueSpan.
type ConsumerState struct {
	// Loaded is true when the Adjudicator holds the deadlines of all the
	// deliveries of the Consumer.
	Loaded bool
	// Due is true when a delivery expired, and NextDue is the earliest
	// deadline of a delivery after the current leader time, in microseconds
	// since the Unix epoch, which holds no value when no delivery has one.
	Due     bool
	NextDue opt.Val[ids.EpochMicros]
}

// ConsumerState returns what the Adjudicator knows of the deliveries of the
// Consumer id at the leader time now.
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
	now := ids.EpochMicrosOf(a.clock.Now())
	cs.classify(s, now)
	st := ConsumerState{Loaded: s.loaded, Due: len(s.expired) > 0}
	if next, ok := s.nextDue(); ok {
		st.NextDue = opt.Some(next)
	}
	return st, nil
}

// runConsumer is the state of a Consumer as a run changes it.
type runConsumer struct {
	id      ids.ObjectID
	def     Consumer
	s       *runStream
	queue   bool
	sched   *consumerSched
	meta    consumerkey.ConsumerShardMeta
	metaHas bool
	tenants []*runCTenant
	byPart  map[string]*runCTenant
	// dlqAge and waitDue are the keys of the oldest events in the DLQs of
	// the tenants, and of the earliest waiting events of the tenants.
	dlqAge  *kvcache.Window
	waitDue *kvcache.Window
	// touched holds the tenants whose state the run changed, truncated the
	// tenants whose state it deleted, forgotten the tenants whose band in
	// the Stream a SEEK deleted, and timers the changes of the deadlines of
	// the deliveries, in order.
	touched   map[string]bool
	truncated map[string]bool
	forgotten map[string]bool
	timers    []timerOp
	// notify is true when the Consumer can deliver more after the run.
	notify bool
	// skips holds the cursors of the scans that a decision moved, released
	// the tenants whose ordering keys the run released, and inserted the
	// lowest place of an event that the run made wait for a delivery in
	// either band, as a key of the band in the Stream, for each tenant.
	skips    map[string][]byte
	released map[string]bool
	inserted map[string][]byte
	// plan is the change of the scheduler of a decision of the deliveries,
	// walk what a step of the loader walk over the tenants read, and
	// backfill the next key of the walk of the backfill.
	plan       *ringPlan
	walk       *walkResult
	backfill   []byte
	backfilled bool
	// dlqWalk is the next key of the walk of the tenants with events in the
	// DLQ (convergeTenantDLQ), or nil when it ended, for the limit
	// dlqWalkLimit, when dlqWalked is true. dlqRewind is the lowest key of
	// the oldest event of a tenant that the run left above its limit, from
	// which that walk goes on, or nil.
	dlqWalk      []byte
	dlqWalked    bool
	dlqWalkLimit uint64
	dlqRewind    []byte
	// counts is what the run did to the events of the Consumer, which the
	// metrics count once the entry of the run is appended.
	counts ConsumerCounts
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
}

// timerOp is a change of the deadline of a delivery: its new timer, or the
// removal of its timer in the band band when t is nil. The removal names the
// band, so that the move of a delivery to the band out of the Stream, which
// gives it its new timer before it deletes its record in the Stream, keeps
// the new timer.
type timerOp struct {
	id   [16]byte
	band consumerkey.ConsumerBand
	t    *timer
}

// consumerOf returns the Consumer id of the Stream stream in the run, with
// its state on the shard. The returned Step[bool] is false when the set has
// no such Consumer.
func (r *streamRun) consumerOf(id ids.ObjectID, stream logentry.StreamID) (*runConsumer, Step[bool]) {
	if c, found := r.con.cons[id]; found {
		return c, Ready(true)
	}
	def, found := r.con.set.Consumer(id)
	if !found || def.Stream != stream {
		return nil, Ready(false)
	}
	if _, found := r.con.set.Stream(stream); !found {
		return nil, Ready(false)
	}
	val, ab, ok := r.kv.lookup(consumerkey.ConsumerShardMetaKey(id)).Unwrap()
	if !ok {
		return nil, ab.Into[bool]()
	}
	c := &runConsumer{
		id: id, def: def, s: r.stream(stream), queue: def.IsQueue, sched: r.c.cons.sched(id),
		byPart: map[string]*runCTenant{}, dlqAge: kvcache.NewWindow(consumerkey.ConsumerDLQAgeSpan(id)), waitDue: kvcache.NewWindow(consumerkey.ConsumerWaitDueSpan(id)),
		touched: map[string]bool{}, truncated: map[string]bool{}, forgotten: map[string]bool{},
		skips: map[string][]byte{}, released: map[string]bool{}, inserted: map[string][]byte{},
	}
	if v, found := val.Get(); found {
		m, err := consumerkey.DecodeConsumerShardMeta(v)
		if err != nil {
			return nil, Fault[bool](fmt.Errorf("consumer %d: %w", id, err))
		}
		c.meta, c.metaHas = m, true
	}
	r.con.cons[id] = c
	r.con.consList = append(r.con.consList, c)
	return c, Ready(true)
}

// ctenant returns the state of c for the tenant, with its counts.
func (r *streamRun) ctenant(c *runConsumer, tenant keyspace.Tenant) Step[*runCTenant] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return Fault[*runCTenant](err)
	}
	if t, found := c.byPart[string(part)]; found {
		return Ready(t)
	}
	keys, err := consumerkey.NewConsumerTenantKeys(c.id, tenant)
	if err != nil {
		return Fault[*runCTenant](err)
	}
	t := &runCTenant{tenant: tenant, part: part, keys: keys, statsKey: keys.StatsKey()}
	val, ab, ok := r.kv.lookup(t.statsKey).Unwrap()
	if !ok {
		return ab.Into[*runCTenant]()
	}
	if v, found := val.Get(); found {
		st, err := consumerkey.DecodeConsumerTenantStats(v)
		if err != nil {
			return Fault[*runCTenant](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		t.stats, t.has = st, true
	}
	c.byPart[string(part)] = t
	c.tenants = append(c.tenants, t)
	return Ready(t)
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

// cput and cdel write and delete a key of the state of a Consumer. Each is a
// write of the entry that conflicts with a reader of the key.
func (r *streamRun) cput(key, value []byte) { r.kv.putConflict(key, value, false) }

func (r *streamRun) cdel(key []byte) { r.kv.delConflict(key) }

// putMeta writes the state of c on the shard.
func (r *streamRun) putMeta(c *runConsumer) {
	c.metaHas = true
	r.cput(consumerkey.ConsumerShardMetaKey(c.id), consumerkey.EncodeConsumerShardMeta(c.meta))
}

// putCStats writes the counts of t, a tenant of c, or deletes them when t
// has no state left. The counts of a tenant that had a SEEK stay: they
// keep the number of its SEEKs, which the receipts name, and its place. So
// do the counts that still hold the bytes of an event that came back from
// the DLQ, which its settlement takes out after it deletes the event.
func (r *streamRun) putCStats(c *runConsumer, t *runCTenant) {
	c.touched[string(t.part)] = true
	st := t.stats
	if st.PendingCount() == 0 && st.InProcess() == 0 && st.DLQCount == 0 && st.HeldCount == 0 && st.SeekEpoch == 0 && st.InStreamRedrivenBytes == 0 {
		t.has, t.stats = false, consumerkey.ConsumerTenantStats{}
		r.cdel(t.statsKey)
		return
	}
	t.has = true
	r.cput(t.statsKey, consumerkey.EncodeConsumerTenantStats(st))
}

// ensureMeta writes the state of c on the shard when it has none: the place
// where it starts, and whether it still takes the events from before. A
// Queue takes every event of its Stream, which it has from its creation.
func (r *streamRun) ensureMeta(c *runConsumer) {
	if c.metaHas {
		return
	}
	m := consumerkey.ConsumerShardMeta{}
	switch {
	case c.queue:
		m.StartVisibleAt, m.BackfillDone = math.MinInt64, true
	case c.def.Start == ConsumerStartLatest:
		m.StartVisibleAt, m.LatestMode, m.BackfillDone = r.now, true, true
	case c.def.Start == ConsumerStartTime:
		m.StartVisibleAt = c.def.StartAtMicros
	default:
		m.StartVisibleAt = math.MinInt64
	}
	c.meta = m
	r.putMeta(c)
}

// takes reports whether c takes an event that becomes visible at visibleAt.
func (c *runConsumer) takes(visibleAt ids.EpochMicros) bool {
	return c.queue || c.meta.Takes(visibleAt)
}

// consumerEvent returns what the state of a Consumer keeps of the visible
// event of the key by visible_at key with the value v.
func consumerEvent(key []byte, v streamkey.StreamByVisibleAtValue) (consumerkey.ConsumerEvent, error) {
	_, _, visibleAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(key)
	if err != nil {
		return consumerkey.ConsumerEvent{}, err
	}
	return consumerkey.ConsumerEvent{
		StreamEventRef: v.StreamEventRef, Seq: seq, EmittedAt: v.EmittedAt, VisibleAt: visibleAt,
		OrderingKey: v.OrderingKey,
	}, nil
}

// notePlace records in the counts st that an event of the tenant got the
// place pos.
func notePlace(st *consumerkey.ConsumerTenantStats, pos consumerkey.ConsumerQueuePos) {
	switch {
	case pos.QueuedAt > st.LastQueuedAt:
		st.LastQueuedAt, st.NextEnqueueSeq = pos.QueuedAt, pos.EnqueueSeq+1
	case pos.QueuedAt == st.LastQueuedAt && pos.EnqueueSeq >= st.NextEnqueueSeq:
		st.NextEnqueueSeq = pos.EnqueueSeq + 1
	}
}

// addPending makes the event ev of t, a tenant of c, that became visible
// wait for a delivery in the band in the Stream, at its place by visible_at
// and seq.
func (r *streamRun) addPending(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent) Step[struct{}] {
	pos := consumerkey.VisibleQueuePos(ev)
	notePlace(&t.stats, pos)
	return r.queue(c, t, consumerkey.BandInStream, id, pos, consumerkey.ConsumerPending{Event: ev})
}

// queue makes the event id of t, a tenant of c, with the record p wait for
// a delivery in the band b at the place pos.
func (r *streamRun) queue(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, pos consumerkey.ConsumerQueuePos, p consumerkey.ConsumerPending) Step[struct{}] {
	key, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, b, pos, id)
	if err != nil {
		return Fault[struct{}](err)
	}
	value := consumerkey.EncodeConsumerPending(p)
	r.cput(key, value)
	t.pending(b).Insert(key, value)
	if err := r.putUnsettled(c, t, b, id, p.Event, pos); err != nil {
		return Fault[struct{}](err)
	}
	r.noteInserted(c, t, key)
	c.unparkInPlan(string(t.part))
	n := t.stats.Band(b)
	if n.PendingCount == 0 || pos.QueuedAt < n.OldestPendingAt {
		n.OldestPendingAt = pos.QueuedAt
	}
	n.PendingCount++
	r.putCStats(c, t)
	c.notify = true
	return Ready(struct{}{})
}

// noteInserted records that the run added the key key of an event of t, a
// tenant of c, that waits for a delivery in either band, so that the scan
// of the tenant starts again before it when its cursor is after it.
func (r *streamRun) noteInserted(c *runConsumer, t *runCTenant, key []byte) {
	part := string(t.part)
	at := t.atBand(consumerkey.BandInStream, key)
	if low, ok := c.inserted[part]; !ok || bytes.Compare(at, low) < 0 {
		c.inserted[part] = at
	}
	if skip, ok := c.skips[part]; ok && len(skip) > 0 && bytes.Compare(at, skip) < 0 {
		c.skips[part] = nil
	}
}

// putUnsettled writes the keys of the event ev of t, a tenant of c, with the
// event ID id and the place pos, among the events of the band b that are not
// settled: by sequence number, and by ordering key when it has one.
func (r *streamRun) putUnsettled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, ev consumerkey.ConsumerEvent, pos consumerkey.ConsumerQueuePos) error {
	key, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, b, ev.Seq)
	if err != nil {
		return err
	}
	value := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: ev.Pos, Place: pos})
	r.cput(key, value)
	t.unsettled(b).Insert(key, value)
	if orderingKey, ok := ev.OrderingKey.Get(); ok {
		ord, err := consumerkey.ConsumerUnsettledByOrdKey(c.id, t.tenant, b, orderingKey, ev.Seq)
		if err != nil {
			return err
		}
		r.cput(ord, streamkey.EncodeStreamEventIDValue(id))
	}
	return nil
}

// dropUnsettled deletes the keys that putUnsettled wrote for the event ev.
func (r *streamRun) dropUnsettled(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, ev consumerkey.ConsumerEvent) error {
	key, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, b, ev.Seq)
	if err != nil {
		return err
	}
	r.cdel(key)
	t.unsettled(b).Remove(key)
	if orderingKey, ok := ev.OrderingKey.Get(); ok {
		ord, err := consumerkey.ConsumerUnsettledByOrdKey(c.id, t.tenant, b, orderingKey, ev.Seq)
		if err != nil {
			return err
		}
		r.cdel(ord)
	}
	return nil
}

// removePending deletes the key key of an event ev of t, a tenant of c,
// that waits for a delivery in the band b and joined the queue at queuedAt.
// The event stays among the events that are not settled when keep is true.
func (r *streamRun) removePending(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, key []byte, queuedAt ids.EpochMicros, ev consumerkey.ConsumerEvent, keep bool) Step[struct{}] {
	n := t.stats.Band(b)
	if n.PendingCount == 0 {
		return Fault[struct{}](fmt.Errorf("consumer %d deletes an event that waits for a delivery of a tenant with none", c.id))
	}
	r.cdel(key)
	t.pending(b).Remove(key)
	if !keep {
		if err := r.dropUnsettled(c, t, b, ev); err != nil {
			return Fault[struct{}](err)
		}
	}
	n.PendingCount--
	if n.PendingCount == 0 {
		n.OldestPendingAt = 0
	} else if queuedAt == n.OldestPendingAt {
		fkv, ab, ok := r.kv.first(t.pending(b)).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			return Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events that wait for a delivery and no such key", c.id, n.PendingCount))
		}
		_, _, _, pos, _, err := consumerkey.DecodeConsumerPendingKey(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		n.OldestPendingAt = pos.QueuedAt
	}
	r.putCStats(c, t)
	return Ready(struct{}{})
}

// activeOf returns the record of the event id of t, a tenant of c, in
// process, with its band. The returned Step[bool] is false when it has none.
func (r *streamRun) activeOf(c *runConsumer, t *runCTenant, id [16]byte) (consumerkey.ConsumerInflight, consumerkey.ConsumerBand, Step[bool]) {
	var zero consumerkey.ConsumerInflight
	for _, b := range bands {
		fv, ab, ok := r.activeIn(c, t, b, id).Unwrap()
		if !ok {
			return zero, 0, ab.Into[bool]()
		}
		if f, found := fv.Get(); found {
			return f, b, Ready(true)
		}
	}
	return zero, 0, Ready(false)
}

// activeIn returns the record of the event id of t, a tenant of c, in
// process in the band b.
func (r *streamRun) activeIn(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte) Step[opt.Val[consumerkey.ConsumerInflight]] {
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return Fault[opt.Val[consumerkey.ConsumerInflight]](err)
	}
	val, ab, ok := r.kv.lookup(key).Unwrap()
	if !ok {
		return ab.Into[opt.Val[consumerkey.ConsumerInflight]]()
	}
	v, found := val.Get()
	if !found {
		return Ready(opt.None[consumerkey.ConsumerInflight]())
	}
	f, err := consumerkey.DecodeConsumerInflight(v)
	if err != nil {
		return Fault[opt.Val[consumerkey.ConsumerInflight]](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	return Ready(opt.Some(f))
}

// waiting reports whether the event of f waits for its next delivery.
func waiting(f consumerkey.ConsumerInflight) bool { return !f.Delivering() }

// stateKey returns the key of the event id of t, a tenant of c, with the
// record f in the band b by state.
func (r *streamRun) stateKey(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, f consumerkey.ConsumerInflight) ([]byte, error) {
	return consumerkey.ConsumerStateDueKey(c.id, t.tenant, b, f.State, f.DueAt, f.Event.Seq)
}

// putActive writes the record f of the event id of t, a tenant of c, in
// process in the band b, in place of the record old, or as a new record
// when old is nil, with its key by state, and counts it. It writes the
// counts of t when they changed.
func (r *streamRun) putActive(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight, old *consumerkey.ConsumerInflight) Step[struct{}] {
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return Fault[struct{}](err)
	}
	before := t.stats
	wasWaiting := t.stats.Waiting() > 0
	moved := old == nil || old.State != f.State || old.DueAt != f.DueAt
	if old != nil && moved {
		oldKey, err := r.stateKey(c, t, b, *old)
		if err != nil {
			return Fault[struct{}](err)
		}
		r.cdel(oldKey)
		t.state(b, old.State).Remove(oldKey)
	}
	if moved {
		newKey, err := r.stateKey(c, t, b, f)
		if err != nil {
			return Fault[struct{}](err)
		}
		ref := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: f.Event.Pos, Place: f.Place})
		r.cput(newKey, ref)
		t.state(b, f.State).Insert(newKey, ref)
	}
	value := consumerkey.EncodeConsumerInflight(f)
	r.cput(key, value)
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
	switch {
	case f.Delivering():
		r.leave(DeadlineAckWait, f.DueAt)
	case moved && f.DueAt > r.now:
		r.leave(DeadlineRedelivery, f.DueAt)
	}
	switch {
	case f.Delivering():
		c.timers = append(c.timers, timerOp{id: id, t: &timer{id: id, part: string(t.part), band: b, due: f.DueAt, seq: f.Event.Seq, index: -1}})
	case old != nil && old.Delivering():
		c.timers = append(c.timers, timerOp{id: id, band: b})
	}
	if waiting(f) && f.DueAt <= r.now {
		c.unparkInPlan(string(t.part))
	}
	c.touched[string(t.part)] = true
	return Ready(struct{}{})
}

// removeActive deletes the record f of the event id of t, a tenant of c, in
// process in the band b: its key by state, the ordering key that it holds,
// and its keys among the events that are not settled.
func (r *streamRun) removeActive(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) Step[struct{}] {
	n := t.stats.Band(b)
	if n.Of(f.State) == 0 || c.meta.ShardInProcessCount == 0 || (f.Delivering() && c.meta.ShardDeliveringCount == 0) {
		return Fault[struct{}](fmt.Errorf("consumer %d deletes an event in process, and its counts hold none", c.id))
	}
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return Fault[struct{}](err)
	}
	stateKey, err := r.stateKey(c, t, b, f)
	if err != nil {
		return Fault[struct{}](err)
	}
	if _, ab, ok := r.releaseKey(c, t, b, id, f.Event).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	wasWaiting := t.stats.Waiting() > 0
	r.cdel(key)
	r.cdel(stateKey)
	t.active(b).Remove(key)
	t.state(b, f.State).Remove(stateKey)
	if err := r.dropUnsettled(c, t, b, f.Event); err != nil {
		return Fault[struct{}](err)
	}
	n.Add(f.State, -1)
	c.meta.ShardInProcessCount--
	if f.Delivering() {
		c.meta.ShardDeliveringCount--
		c.timers = append(c.timers, timerOp{id: id, band: b})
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
	c.notify = true
	return Ready(struct{}{})
}

// releaseKey releases the ordering key of the event ev of t, a tenant of
// c, with the event ID id in the band b, when the event holds it.
func (r *streamRun) releaseKey(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, ev consumerkey.ConsumerEvent) Step[struct{}] {
	orderingKey, ok := ev.OrderingKey.Get()
	if !ok {
		return Ready(struct{}{})
	}
	lock, err := r.lockOf(c, t, b, orderingKey)
	if err != nil {
		return Fault[struct{}](err)
	}
	val, ab, ok := r.kv.lookup(lock).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	v, found := val.Get()
	if !found || !bytes.Equal(v, id[:]) {
		return Ready(struct{}{})
	}
	n := t.stats.Band(b)
	if n.BlockedKeyCount == 0 {
		return Fault[struct{}](fmt.Errorf("consumer %d releases an ordering key, and its counts hold none", c.id))
	}
	r.cdel(lock)
	n.BlockedKeyCount--
	c.released[string(t.part)] = true
	c.skips[string(t.part)] = nil
	return Ready(struct{}{})
}

// syncWait moves the key of t, a tenant of c, among the earliest waiting
// events after a change of its waiting events: wasWaiting says that it had
// such events before the change, removedAt is the time of a waiting event
// that the change took away, and addedAt the time of one that it added.
func (r *streamRun) syncWait(c *runConsumer, t *runCTenant, wasWaiting bool, removedAt, addedAt *ids.EpochMicros) Step[struct{}] {
	has := t.stats.Waiting() > 0
	var err error
	switch {
	case !has:
		err = r.moveWait(c, t, wasWaiting, false, 0)
	case !wasWaiting:
		if addedAt == nil {
			return Fault[struct{}](fmt.Errorf("consumer %d has a tenant with waiting events that no change added", c.id))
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
		return Fault[struct{}](err)
	}
	return Ready(struct{}{})
}

// moveWait deletes the key of t, a tenant of c, among the earliest waiting
// events, when it had one, and writes its key at the time at, when it has
// waiting events. A fenced tenant has no such key: its waiting events wait
// for the end of the fence, and the time at stays in its counts alone.
func (r *streamRun) moveWait(c *runConsumer, t *runCTenant, had, has bool, at ids.EpochMicros) error {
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
	if r.fenced(t.tenant) {
		return nil
	}
	return r.putWait(c, t)
}

// dropWait deletes the key of t, a tenant of c with waiting events, among
// the earliest waiting events.
func (r *streamRun) dropWait(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerWaitDueKey(c.id, t.stats.WaitDueAt, t.tenant)
	if err != nil {
		return err
	}
	r.cdel(key)
	c.waitDue.Remove(key)
	return nil
}

// putWait writes the key of t, a tenant of c with waiting events, among the
// earliest waiting events, at the time of its earliest waiting event.
func (r *streamRun) putWait(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerWaitDueKey(c.id, t.stats.WaitDueAt, t.tenant)
	if err != nil {
		return err
	}
	r.cput(key, []byte{})
	c.waitDue.Insert(key, []byte{})
	return nil
}

// earliestWait returns the earliest time at which a waiting event of t, a
// tenant of c with waiting events, is due, from its keys by state.
func (r *streamRun) earliestWait(c *runConsumer, t *runCTenant) Step[ids.EpochMicros] {
	at, found := ids.EpochMicros(math.MaxInt64), false
	for _, b := range bands {
		for _, state := range waitingStates {
			if t.stats.Band(b).Of(state) == 0 {
				continue
			}
			fkv, ab, ok := r.kv.first(t.state(b, state)).Unwrap()
			if !ok {
				return ab.Into[ids.EpochMicros]()
			}
			kv, got := fkv.Get()
			if !got {
				return Fault[ids.EpochMicros](fmt.Errorf("consumer %d has a tenant with waiting events and no key of them by state", c.id))
			}
			_, _, _, _, due, _, err := consumerkey.DecodeConsumerStateDueKey(kv.Key)
			if err != nil {
				return Fault[ids.EpochMicros](err)
			}
			at, found = min(at, due), true
		}
	}
	if !found {
		return Fault[ids.EpochMicros](fmt.Errorf("consumer %d has a tenant with waiting events in none of its bands", c.id))
	}
	return Ready(at)
}

// lockOf returns the key of the ordering key orderingKey of t, a tenant of
// c, in the band b.
func (r *streamRun) lockOf(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, orderingKey string) ([]byte, error) {
	return consumerkey.ConsumerOrderingKey(c.id, t.tenant, b, orderingKey)
}

// locked reports whether an event in process of t, a tenant of c, in either
// band holds the ordering key orderingKey.
func (r *streamRun) locked(c *runConsumer, t *runCTenant, orderingKey string) Step[bool] {
	var g PreloadGather
	held := false
	for _, b := range bands {
		if t.stats.Band(b).BlockedKeyCount == 0 {
			continue
		}
		key, err := r.lockOf(c, t, b, orderingKey)
		if err != nil {
			return Fault[bool](err)
		}
		v, ab, ok := Gather(&g, r.kv.lookup(key))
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
	return Ready(held)
}

// queueLeave records that the event ev of t, a tenant of the Queue c, left
// the Queue: it was settled or moved to the DLQ. Its bytes no longer count
// in the size limits of the Queue, and its position is deleted when
// deletePos is true.
func (r *streamRun) queueLeave(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent, deletePos bool) Step[struct{}] {
	s := c.s
	var g PreloadGather
	if _, ab, ok := Gather(&g, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := Gather(&g, r.tenant(s, t.tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	if st.stats.VisibleCount == 0 || st.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		return Fault[struct{}](fmt.Errorf("queue %d takes away an event of %d bytes, and its counts do not hold it", c.id, size))
	}
	st.stats.VisibleCount--
	st.stats.VisibleBytes -= size
	s.shard.VisibleCount--
	s.shard.VisibleBytes -= size
	s.shardDirty = true
	if deletePos {
		s.deleted = append(s.deleted, ev.Pos)
	}
	r.gone(s, st, ev.Pos)
	if c.def.Limits.IsSchedule {
		return r.tickLeft(c.id, ev.Seq)
	}
	return Ready(struct{}{})
}

// queueEnter records that the event ev of t, a tenant of the Queue c, came
// back to the Queue from its DLQ: its bytes count in the size limits of the
// Queue again, and the Queue holds its position.
func (r *streamRun) queueEnter(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) Step[struct{}] {
	s := c.s
	var g PreloadGather
	if _, ab, ok := Gather(&g, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := Gather(&g, r.tenant(s, t.tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	wasLive := st.live()
	st.stats.VisibleCount++
	st.stats.VisibleBytes += size
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	switch {
	case !wasLive:
		st.has, st.stats.MinLivePos = true, ev.Pos
		r.kv.put(minPosKey(s, st), st.part, false)
	case ev.Pos < st.stats.MinLivePos:
		r.kv.del(minPosKey(s, st))
		st.stats.MinLivePos = ev.Pos
		r.kv.put(minPosKey(s, st), st.part, false)
	}
	r.putStats(st)
	return Ready(struct{}{})
}

// queueFits fails with BUFFER_FULL or TENANT_QUOTA_EXCEEDED when size more
// bytes of events of the tenant t of the Queue c pass a size limit of the
// Queue.
func (r *streamRun) queueFits(c *runConsumer, t *runCTenant, size uint64) Step[struct{}] {
	s := c.s
	var g PreloadGather
	if _, ab, ok := Gather(&g, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := Gather(&g, r.tenant(s, t.tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	lim := c.def.Limits
	kind, objectType := limitsKind(lim)
	//msgcheck:allow the type and the name of the queue or the schedule name an object, which an error can hold
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, c.def.Name)}
	if _, b := st.stats.Events(); t.tenant.HasTenant() && !fitsLimit(b, size, lim.MaxSizePerTenant) {
		most, _ := lim.MaxSizePerTenant.Get()
		//msgcheck:allow the name of the queue names an object, which an error can hold
		return Fault[struct{}](dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the tenant has %d bytes of events in the queue %s, and %d bytes more would pass its max_size_per_tenant of %d bytes", b, c.def.Name, size, most), meta...))
	}
	if _, b := s.shard.Events(); !fitsLimit(b, size, lim.MaxSize) {
		most, _ := lim.MaxSize.Get()
		//msgcheck:allow the kind and the name of the queue or the schedule name an object, which an error can hold
		return Fault[struct{}](dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard, and %d bytes more would pass its max_size of %d bytes", kind, c.def.Name, b, size, most), meta...))
	}
	return Ready(struct{}{})
}

// opTenant returns the Consumer id of the Stream stream, with its state for
// the tenant tenant, for an operation of a transaction on its DLQ or its
// place. The request was built in the catalog of the run, where the Consumer
// is. ok is false when the run does not have what it needs, or the Consumer
// is not there, or its drop goes on (errConsumerDropping).
func (r *streamRun) opTenant(id ids.ObjectID, stream logentry.StreamID, tenant keyspace.Tenant) (*runConsumer, *runCTenant, Abort, bool) {
	c, step := r.consumerOf(id, stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return nil, nil, ab, false
	}
	if !found {
		c = nil
	}
	if err := opConsumer(c, id, stream); err != nil {
		return nil, nil, Abort{err: err}, false
	}
	t, ab, ok := r.ctenant(c, tenant).Unwrap()
	if !ok {
		return nil, nil, ab, false
	}
	return c, t, Abort{}, true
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
	case c.sched.dropping:
		return errConsumerDropping
	}
	return nil
}

// backfill takes a step of the backfill of the Consumer of op: it walks the
// tenants of the Stream in the order of their keys, and gives the Consumer
// each visible event that it takes and does not have yet: the events from
// its start_at. The Consumer delivers
// nothing before its backfill ends, so each event that it took still waits
// for a delivery, and a backfill that a new leader runs again from the start
// adds no event twice. A tenant that had a SEEK takes its events from the
// SEEK instead, so the backfill skips it. After that backfill ends, a step goes on with the
// backfills of the SEEKs (seekBackfill).
func (r *streamRun) backfill(op commitrequest.ConsumerBackfill) Step[struct{}] {
	c, step := r.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropping {
		return Ready(struct{}{})
	}
	r.ensureMeta(c)
	if c.meta.BackfillDone {
		return r.seekBackfill(c)
	}
	s := c.s
	group := streamkey.StreamEventGroupSpan(s.id)
	pos := c.sched.backfill
	if pos == nil {
		pos = group.Start
	}
	added, limit := 0, commitrequest.MaxBackfilledEvents()
	for {
		if added >= limit || r.con.scanned > r.c.cons.maxScan {
			c.backfill, c.backfilled = pos, true
			r.sched.More = true
			return Ready(struct{}{})
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		r.kv.loads.wantLoose(w.Span(), 1)
		fkv, ab, ok := r.kv.first(w).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			break
		}
		_, tenant, _, err := streamkey.DecodeStreamEventPrefix(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		scope, err := streamkey.StreamEventSpan(s.id, tenant.Scope())
		if err != nil {
			return Fault[struct{}](err)
		}
		var initG PreloadGather
		t, ab, ok := Gather(&initG, r.tenant(s, tenant))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		ct, ab, ok := Gather(&initG, r.ctenant(c, tenant))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := initG.Done().Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		index := t.byVisible().Span()
		if bytes.Compare(pos, index.End) >= 0 || t.stats.VisibleCount == 0 || ct.stats.SeekEpoch > 0 {
			pos = scope.End
			continue
		}
		from := pos
		if bytes.Compare(from, index.Start) < 0 {
			from = index.Start
		}
		iw := kvcache.NewWindow(keyspace.Span{Start: from, End: index.End})
		r.kv.loads.wantLoose(iw.Span(), streamWindow)
		if _, ab, ok := r.kv.load(iw).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries := iw.Peek(streamWindow)
		n, next, step := r.backfillEntries(c, s, t, entries, limit-added)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		added += n
		switch {
		case next != nil:
			pos = next
		case !iw.Complete() || len(entries) == streamWindow:
			pos = append(bytes.Clone(entries[len(entries)-1].Key), 0)
		default:
			pos = scope.End
		}
	}
	c.meta.BackfillDone = true
	r.putMeta(c)
	c.backfill, c.backfilled = nil, true
	c.notify = true
	w := kvcache.NewWindow(consumerkey.ConsumerSeekSpan(c.id))
	r.kv.loads.wantLoose(w.Span(), 1)
	fkv, ab, ok := r.kv.first(w).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	r.sched.More = r.sched.More || fkv.IsSome()
	return Ready(struct{}{})
}

// backfillEntries gives c the events of entries, keys of t, a tenant of s,
// in the index that the backfill of c reads, at most limit of them. It reads
// every key that it needs before it changes anything, so that a run that
// misses keys reads them all at once. next is the key at which the backfill
// stops within entries, or nil when it took them all.
func (r *streamRun) backfillEntries(c *runConsumer, s *runStream, t *runTenant, entries []commitrequest.KeyValue, limit int) (n int, next []byte, step Step[struct{}]) {
	type candidate struct {
		ev consumerkey.ConsumerEvent
		id [16]byte
	}
	var cands []candidate
	var g PreloadGather
	ct, ab, hasCT := Gather(&g, r.ctenant(c, t.tenant))
	if !hasCT && ab.IsFault() {
		return 0, nil, ab.Into[struct{}]()
	}
	for _, e := range entries {
		r.con.scanned++
		_, _, visibleAt, _, err := streamkey.DecodeStreamByVisibleAtKey(e.Key)
		if err != nil {
			return 0, nil, Fault[struct{}](err)
		}
		key, value := e.Key, e.Value
		v, err := streamkey.DecodeStreamByVisibleAtValue(value)
		if err != nil {
			return 0, nil, Fault[struct{}](err)
		}
		if !c.takes(visibleAt) {
			continue
		}
		ev, err := consumerEvent(key, v)
		if err != nil {
			return 0, nil, Fault[struct{}](err)
		}
		pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), v.EventID)
		if err != nil {
			return 0, nil, Fault[struct{}](err)
		}
		val, ab, ok := Gather(&g, r.kv.lookup(pkey))
		if !ok {
			if ab.IsFault() {
				return 0, nil, ab.Into[struct{}]()
			}
			continue
		}
		if !val.IsSome() {
			cands = append(cands, candidate{ev: ev, id: v.EventID})
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return 0, nil, ab.Into[struct{}]()
	}
	for i, x := range cands {
		if i == limit {
			key, err := streamkey.StreamByVisibleAtKey(s.id, t.tenant, x.ev.VisibleAt, x.ev.Seq)
			if err != nil {
				return 0, nil, Fault[struct{}](err)
			}
			return i, key, Ready(struct{}{})
		}
		if _, ab, ok := r.addPending(c, ct, x.id, x.ev).Unwrap(); !ok {
			return 0, nil, ab.Into[struct{}]()
		}
	}
	return len(cands), nil, Ready(struct{}{})
}

// detach takes a step of the drop of the Consumer id from the shard: it
// deletes the state of its tenants, one range for each, with the keys
// under the keys of the shard and of the Stream that name them. The returned
// Step[bool] is true when no tenant has state left.
func (r *streamRun) detach(id ids.ObjectID) Step[bool] {
	def, found := r.con.set.Consumer(id)
	if !found {
		return Ready(true)
	}
	c, step := r.consumerOf(id, def.Stream)
	hasC, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if !hasC {
		return Ready(true)
	}
	group := consumerkey.ConsumerStateGroupSpan(id)
	pos := group.Start
	changes := 0
	for {
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		r.kv.loads.wantLoose(w.Span(), walkWindow)
		if _, ab, ok := r.kv.load(w).Unwrap(); !ok {
			return ab.Into[bool]()
		}
		entries := w.Peek(walkWindow)
		next, tenants, err := walkStep(id, entries, pos, !w.Complete() || len(entries) == walkWindow)
		if err != nil {
			return Fault[bool](err)
		}
		var g PreloadGather
		loaded := make([]*runCTenant, 0, len(tenants))
		for _, wt := range tenants {
			t, ab, ok := Gather(&g, r.ctenant(c, wt.tenant))
			if !ok {
				if ab.IsFault() {
					return ab.Into[bool]()
				}
				continue
			}
			loaded = append(loaded, t)
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[bool]()
		}
		for _, t := range loaded {
			if _, ab, ok := r.deleteCTenant(c, t).Unwrap(); !ok {
				return ab.Into[bool]()
			}
			if changes++; changes >= maxConsumerChanges {
				return Ready(false)
			}
		}
		if next == nil {
			return Ready(true)
		}
		pos = next
	}
}
