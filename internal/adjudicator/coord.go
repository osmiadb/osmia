package adjudicator

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/dropfence"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/outboxstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// dropLease tracks one DropFence lease acquired by a request for Consumer id.
type dropLease struct {
	id    ids.ObjectID
	lease dropfence.Lease
}

// consumerHooks holds the unidirectional callbacks from streamDecider to
// the Consumer domain units.
//
//exhaustruct:enforce
type consumerHooks struct {
	fenced             func(tenant keyspace.Tenant) bool
	otherConsumerHolds func(cid ids.ObjectID, sid logentry.StreamID, tn keyspace.Tenant, pos uint64) kvstage.Step[bool]
	routeVisible       func(sid logentry.StreamID, tn keyspace.Tenant, key []byte, v streamkey.StreamByVisibleAtValue) kvstage.Step[struct{}]
	enqueueQueueEvent  func(sid logentry.StreamID, tn keyspace.Tenant, id [16]byte, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}]
	lowestQueuedPos    func(sid logentry.StreamID, tn keyspace.Tenant) kvstage.Step[uint64]
	purgeConsumers     func(sid logentry.StreamID, tn keyspace.Tenant, key []byte, v streamkey.StreamByVisibleAtValue) kvstage.Step[bool]
	truncateConsumers  func(sid logentry.StreamID, tn keyspace.Tenant) kvstage.Step[struct{}]
}

// streamHooks holds the unidirectional callbacks from the Consumer domain
// units to streamDecider operations.
//
//exhaustruct:enforce
type streamHooks struct {
	preloadAllocSeq func(id logentry.StreamID) kvstage.Step[struct{}]
	allocSeq        func(id logentry.StreamID, ev *logentry.StreamEvent) kvstage.Step[allocatedEvent]
	freePos         func(cid ids.ObjectID, sid logentry.StreamID, queue bool, tn keyspace.Tenant, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}]
	queueLeave      func(id logentry.StreamID, tn keyspace.Tenant, ev consumerkey.ConsumerEvent, deletePos bool) kvstage.Step[struct{}]
	queueEnter      func(id logentry.StreamID, tn keyspace.Tenant, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}]
	queueFits       func(id logentry.StreamID, tn keyspace.Tenant, name dberr.Ident, lim commitrequest.StreamLimits, size uint64) kvstage.Step[struct{}]
	streamTenant    func(id logentry.StreamID, tenant keyspace.Tenant) kvstage.Step[*runTenant]
}

// scheduleHooks holds the unidirectional callbacks from the Consumer domain
// units to scheduleDecider operations.
//
//exhaustruct:enforce
type scheduleHooks struct {
	blockingTick func(sched ids.ObjectID, id [16]byte, seq ids.StreamSeq) kvstage.Step[struct{}]
	tickLeft     func(id ids.ObjectID, seq ids.StreamSeq) kvstage.Step[struct{}]
}

// streamScheduleHooks holds the unidirectional callbacks from streamDecider to
// scheduleDecider operations.
//
//exhaustruct:enforce
type streamScheduleHooks struct {
	blockingTick func(sched ids.ObjectID, id [16]byte, seq ids.StreamSeq) kvstage.Step[struct{}]
}

// scheduleStreamHooks holds the unidirectional callbacks from scheduleDecider
// to streamDecider operations.
//
//exhaustruct:enforce
type scheduleStreamHooks struct {
	ensureStream func(id logentry.StreamID)
	shardEvents  func(id logentry.StreamID) kvstage.Step[uint64]
	emit         func(e commitrequest.StreamEmit) kvstage.Step[struct{}]
	lastEmit     func() commitrequest.AssignedEmit
}

var _ outboxstage.DeliverTarget = streamOutboxTarget{}

// streamOutboxTarget implements outboxstage.DeliverTarget over a streamDecider
// without adding adapter methods to streamDecider itself.
type streamOutboxTarget struct {
	d *streamDecider
}

func (t streamOutboxTarget) OutboxPaused() bool     { return t.d.set.OutboxPaused() }
func (t streamOutboxTarget) BackgroundPaused() bool { return t.d.set.BackgroundPaused() }
func (t streamOutboxTarget) ReceiverFenced(dst keyspace.Tenant) bool {
	return t.d.con.fenced(dst)
}

func (streamOutboxTarget) WantTarget(loads *kvstage.Loads, id logentry.StreamID, tn keyspace.Tenant) {
	loads.WantPoint(streamkey.StreamShardStatsKey(id))
	loads.WantPoint(streamkey.StreamEndKey(id))
	if key, err := streamkey.StreamTenantStatsKey(id, tn); err == nil {
		loads.WantPoint(key)
	}
}

func (ot streamOutboxTarget) CheckCapacity(id logentry.StreamID, queue bool, tn keyspace.Tenant, check outboxstage.TargetCheck) kvstage.Step[outboxstage.TargetRoom] {
	d := ot.d
	s := d.stream(id)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[outboxstage.TargetRoom]()
	}
	if _, ab, ok := kvstage.Gather(&initG, d.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[outboxstage.TargetRoom]()
	}
	t, ab, ok := kvstage.Gather(&initG, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[outboxstage.TargetRoom]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[outboxstage.TargetRoom]()
	}
	if c, isQueue := queueOf(d.set, s.id); isQueue != queue || c.Limits.IsSchedule {
		return kvstage.Fault[outboxstage.TargetRoom](fmt.Errorf("an OutboxDeliver to the stream %d says that it is a queue: %v, and the catalog of the request says %v", s.id, queue, isQueue))
	}
	if len(check.Sizes) == 0 {
		return kvstage.Ready(outboxstage.TargetRoom{})
	}
	fit := d.deliveryFits(s, t, check.Limits, check.Sizes)
	if check.RejectWhenZero && fit == 0 {
		return kvstage.Fault[outboxstage.TargetRoom](d.deliveryFull(s, t, check.Limits, check.Name, check.Sizes[0]))
	}
	return kvstage.Ready(outboxstage.TargetRoom{Fit: fit})
}

func (ot streamOutboxTarget) AppendDelivered(id logentry.StreamID, _ bool, tn keyspace.Tenant, item outboxstage.DeliveredEvent) kvstage.Step[struct{}] {
	d := ot.d
	s := d.stream(id)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&initG, d.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := kvstage.Gather(&initG, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	ev, lim := item.Event, item.Limits
	size := ev.Size()
	if !defectOn(defectIgnoresMaxSize) {
		tenantBytes := func() uint64 { _, b := t.stats.Events(); return b }
		for lim.DropOldest && lim.MaxSizePerTenant.IsSome() && t.tenant.HasTenant() && t.stats.VisibleCount > 0 && !fitsLimit(tenantBytes(), size, lim.MaxSizePerTenant) {
			if _, ab, ok := d.removeOldest(s, t).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			d.dropped = true
		}
		shardBytes := func() uint64 { _, b := s.shard.Events(); return b }
		for lim.DropOldest && lim.MaxSize.IsSome() && s.shard.VisibleCount > 0 && !fitsLimit(shardBytes(), size, lim.MaxSize) {
			u, _, step := d.oldestTenant(s)
			found, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if !found {
				return kvstage.Fault[struct{}](fmt.Errorf("stream %d has %d visible events on the shard, and no oldest visible event of a tenant", s.id, s.shard.VisibleCount))
			}
			if _, ab, ok := d.removeOldest(s, u).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			d.dropped = true
		}
	}
	emittedAt := ev.EmittedAt
	wasLive := t.live()
	ref, err := d.place(s, &ev, emittedAt, d.now)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	visible := streamkey.StreamByVisibleAtValue{
		StreamEventRef: ref, EmittedAt: emittedAt, EventID: ev.EventID,
		OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey.Raw()),
	}
	if _, ab, ok := d.becomeVisible(s, t, ev.Seq, d.now, visible).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	d.leaveExpiry(lim, d.now)
	d.added(s, t, wasLive, uint64(ref.Pos))
	return kvstage.Ready(struct{}{})
}

// consumerUnits bundles the per-run Consumer domain units and fence transition
// state so runCoord holds all Consumer state under one non-partial pointer.
//
//exhaustruct:enforce
type consumerUnits struct {
	decider    *consumerDecider
	holds      *consumerHolds
	dlq        *consumerDLQ
	fence      *consumerFencer
	fenceState *runFenceState
	seek       *consumerSeeker
	route      *consumerRouter
	settle     *consumerSettler
	deliver    *consumerDeliverer
}

// runCoord coordinates the domain deciders of one request run over a shared
// kvstage.Stage without modifying the cache until commit:
//
//   - str decides Stream/Queue state and implements outboxstage.DeliverTarget.
//   - con bundles the Consumer domain units and run fence transition state.
//   - sch decides automatic Schedule firing and liquidation state.
//   - ob decides EMIT ASYNC INTO outbox and inbox/retired dedup state.
type runCoord struct {
	kv    *kvstage.Stage
	now   ids.EpochMicros
	at    time.Time
	sched TransitionSchedule

	str *streamDecider
	con *consumerUnits
	sch *scheduleDecider
	ob  *outboxstage.Decider
}

// noStreamRun is the run of a request with no StreamOps. It writes nothing.
var noStreamRun runCoord

// leave records that the operation of the run left a deadline of kind at at.
func (r *runCoord) leave(_ DeadlineKind, at ids.EpochMicros) {
	if next, ok := r.sched.NextDue.Get(); !ok || at < next {
		r.sched.NextDue = opt.Some(at)
	}
}

// leaveExpiry records the expiry deadline of an event visible at visibleAt.
func (r *runCoord) leaveExpiry(lim commitrequest.StreamLimits, visibleAt ids.EpochMicros) {
	if maxAge, ok := lim.MaxAge.Get(); ok && visibleAt <= ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		r.leave(DeadlineMaxAge, visibleAt.Add(maxAge))
	}
}

func (r *runCoord) setMore(more bool) { r.sched.More = more }

func (r *runCoord) finish() kvstage.Step[struct{}] {
	if r.str == nil {
		return kvstage.Ready(struct{}{})
	}
	return r.str.finish()
}

func (r *runCoord) mutations() []logentry.Mutation {
	if r.kv == nil || r.str == nil || (len(r.str.streams) == 0 && !r.kv.WritesState()) {
		return nil
	}
	out := r.kv.Mutations()
	return append(out, r.str.mutations()...)
}

func (r *runCoord) emits() []commitrequest.AssignedEmit {
	if r.str == nil {
		return nil
	}
	return r.str.emits
}

func (r *runCoord) deliveries() []commitrequest.Delivery {
	if r.con == nil {
		return nil
	}
	return r.con.deliver.deliveries
}

func (r *runCoord) more() bool {
	return r.sched.More || (r.ob != nil && r.ob.More())
}

func (r *runCoord) nextDue() opt.Val[ids.EpochMicros] { return r.sched.NextDue }

func (r *runCoord) tickGone() bool { return r.sch != nil && r.sch.tickGone }

func (r *runCoord) skipped() map[ids.ObjectID]ScheduleSkips {
	if r.sch == nil {
		return nil
	}
	return r.sch.skipped
}

func (r *runCoord) writes() []commitrequest.Range {
	if r.kv == nil {
		return nil
	}
	return r.kv.Writes()
}

func (r *runCoord) outboxUsedLSN() bool { return r.ob != nil && r.ob.UsedLSN() }

func (r *runCoord) outboxNext() logentry.LSN {
	if r.ob == nil {
		return 0
	}
	return r.ob.Next()
}

func (r *runCoord) outboxDeliver() []commitrequest.OutboxDeliverOutcome {
	if r.ob == nil {
		return nil
	}
	return r.ob.DeliverOutcomes()
}

func (r *runCoord) outboxDelivered() uint64 {
	if r.ob == nil {
		return 0
	}
	return r.ob.Delivered()
}

func (r *runCoord) outboxDiscarded() uint64 {
	if r.ob == nil {
		return 0
	}
	return r.ob.Discarded()
}

func (r *runCoord) outboxSweepNext() opt.Val[[]byte] {
	if r.ob == nil {
		return opt.None[[]byte]()
	}
	return r.ob.SweepNext()
}

func (r *runCoord) outboxDiscardCause() string {
	if r.ob == nil {
		return ""
	}
	return r.ob.DiscardCause()
}

// outboxStep carries the prospective entry LSN and sender tenant for
// EMIT ASYNC INTO operations of a request.
type outboxStep struct {
	next   logentry.LSN
	sender keyspace.Tenant
}

// newRun returns a runCoord on the state after the last entry at leader time
// now, with the ConsumerSet of the catalog version that loads names. ok is
// false when the cache does not hold that set; loads then asks preload for it.
func (c *streamCache) newRun(loads *streamLoads, now time.Time, nextLSN logentry.LSN) (*runCoord, bool) {
	set := c.cons.set
	if loads != nil && (set == nil || set.Catalog() != loads.catalog) {
		switch {
		case c.cons.source == nil:
			set = noConsumers{catalog: loads.catalog}
			c.cons.set = set
		case loads.set != nil && loads.set.Catalog() == loads.catalog:
			c.cons.adopt(loads.set)
			set = loads.set
		default:
			loads.set, loads.needSet = nil, true
			return nil, false
		}
	}
	if set == nil {
		set = noConsumers{}
	}
	at := now.Truncate(time.Microsecond)
	epochNow := ids.EpochMicrosOf(at)
	var kvLoads *kvstage.Loads
	if loads != nil {
		kvLoads = loads.kv
	}
	stage := c.cache.NewStage(kvLoads)
	r := &runCoord{
		kv:  stage,
		now: epochNow,
		at:  at,
	}
	str := &streamDecider{
		kv:          stage,
		now:         epochNow,
		at:          at,
		set:         set,
		leave:       r.leave,
		leaveExpiry: r.leaveExpiry,
		setMore:     r.setMore,
		byID:        map[logentry.StreamID]*runStream{},
	}
	sch := &scheduleDecider{
		kv:       stage,
		now:      epochNow,
		set:      set,
		newID:    c.newID,
		diskFull: c.diskFull,
		str: scheduleStreamHooks{
			ensureStream: str.ensureStream,
			shardEvents:  str.shardEvents,
			emit:         str.emit,
			lastEmit:     str.lastEmit,
		},
		leave: r.leave,
	}
	fenceState := &runFenceState{cons: &c.cons, change: opt.None[runFence]()}
	con := &consumerDecider{
		kv:   stage,
		cons: &c.cons,
		now:  epochNow,
		set:  set,
		str: streamHooks{
			preloadAllocSeq: str.PreloadAllocSeq,
			allocSeq:        str.AllocSeq,
			freePos:         str.FreePos,
			queueLeave:      str.QueueLeave,
			queueEnter:      str.QueueEnter,
			queueFits:       str.QueueFits,
			streamTenant:    str.streamTenant,
		},
		sch: scheduleHooks{
			blockingTick: sch.blockingTick,
			tickLeft:     sch.tickLeft,
		},
		leave:    r.leave,
		setMore:  r.setMore,
		fence:    fenceState,
		consMap:  map[ids.ObjectID]*runConsumer{},
		consList: nil,
		scanned:  0,
	}
	holds := &consumerHolds{core: con}
	dlq := &consumerDLQ{core: con, holds: holds}
	fence := &consumerFencer{core: con, state: fenceState}
	seek := &consumerSeeker{core: con, holds: holds}
	route := &consumerRouter{core: con, holds: holds}
	settle := &consumerSettler{core: con, holds: holds, dlq: dlq}
	deliver := &consumerDeliverer{
		core:       con,
		settle:     settle,
		deliveries: nil,
	}
	str.con = consumerHooks{
		fenced:             fenceState.fenced,
		otherConsumerHolds: holds.otherConsumerHolds,
		routeVisible:       route.routeVisible,
		enqueueQueueEvent:  route.enqueueQueueEvent,
		lowestQueuedPos:    route.lowestQueuedPos,
		purgeConsumers:     route.purgeConsumers,
		truncateConsumers:  route.truncateConsumers,
	}
	str.sch = streamScheduleHooks{
		blockingTick: sch.blockingTick,
	}
	r.str = str
	r.con = &consumerUnits{
		decider:    con,
		holds:      holds,
		dlq:        dlq,
		fence:      fence,
		fenceState: fenceState,
		seek:       seek,
		route:      route,
		settle:     settle,
		deliver:    deliver,
	}
	r.sch = sch
	r.ob = outboxstage.NewDecider(&c.outbox, stage, streamOutboxTarget{d: str}, nextLSN, epochNow, at)
	return r, true
}

// heldDelivery returns the outcomes of an OutboxDeliver held back by PAUSE
// OUTBOX or a fence of its receiver before promoting or expiring anything.
func (c *streamCache) heldDelivery(ops []commitrequest.StreamOp, loads *streamLoads, now time.Time) (outcomes []commitrequest.OutboxDeliverOutcome, held, retry bool, err error) {
	if len(ops) != 1 {
		return nil, false, false, nil
	}
	if _, ok := ops[0].(commitrequest.OutboxDeliver); !ok {
		return nil, false, false, nil
	}
	r, ok := c.newRun(loads, now, 0)
	if !ok {
		return nil, false, true, nil
	}
	outcomes, held, err = outboxstage.HeldDelivery(ops, streamOutboxTarget{d: r.str})
	return outcomes, held, false, err
}

// prepare decides ops at leader time now without modifying the cache. It
// returns (nil, nil) when more state must be preloaded.
func (c *streamCache) prepare(ops []commitrequest.StreamOp, loads *streamLoads, now time.Time, fence fenceStep, ob outboxStep) (*runCoord, error) {
	if len(ops) == 0 && !fence.out.Writes() {
		return &noStreamRun, nil
	}
	if loads == nil {
		return nil, errors.New("a request that changes the fence of its tenant has no reads of the state of the Streams")
	}
	r, ok := c.newRun(loads, now, ob.next)
	if !ok {
		return nil, nil
	}
	if fence.out.Fenced {
		if _, ab, ok := r.con.fence.fenceTenant(fence.tenant).Unwrap(); !ok {
			return nil, ab.Err()
		}
	}
	var expiryG kvstage.PreloadGather
	if !r.str.set.BackgroundPaused() || defectOn(defectBackgroundPausedIgnored) {
		for _, op := range ops {
			lim, ok := op.PreEmitExpiry()
			id, named := op.StreamID()
			if !ok || !named {
				continue
			}
			s := r.str.stream(id)
			if s.expiryDone {
				continue
			}
			s.expiryDone = true
			if maxAge, ok := lim.MaxAge.Get(); ok {
				if _, ab, ok := kvstage.Gather(&expiryG, r.str.expire(s, maxAge, -1)); !ok && ab.IsFault() {
					return nil, ab.Err()
				}
			}
		}
	}
	if _, ab, ok := expiryG.Done().Unwrap(); !ok {
		return nil, ab.Err()
	}
	var opG kvstage.PreloadGather
	var tainted []logentry.StreamID
	run := opRun{r: r, ops: ops, sender: ob.sender}
	for _, op := range ops {
		id, named := op.StreamID()
		if named && slices.Contains(tainted, id) {
			continue
		}
		if !named && len(tainted) > 0 {
			continue
		}
		run.step = kvstage.Missing[struct{}]()
		if err := op.AcceptStreamOp(&run); err != nil {
			return nil, err
		}
		if _, ab, ok := run.step.Unwrap(); !ok {
			if ab.IsFault() {
				// Return corruption and internal faults immediately so a
				// preload miss never masks them. Defer user errors behind
				// an earlier miss so operations report errors in order.
				if _, isUser := errors.AsType[*dberr.Error](ab.Err()); !isUser || len(tainted) == 0 {
					return nil, ab.Err()
				}
				tainted = append(tainted, id)
				continue
			}
			_, _, _ = kvstage.Gather(&opG, run.step)
			if !named {
				return nil, nil
			}
			tainted = append(tainted, id)
		}
	}
	if _, ab, ok := opG.Done().Unwrap(); !ok {
		return nil, ab.Err()
	}
	if fence.out.Unfenced {
		if _, ab, ok := r.con.fence.unfenceTenant(fence.tenant).Unwrap(); !ok {
			return nil, ab.Err()
		}
	}
	if _, ab, ok := r.finish().Unwrap(); !ok {
		return nil, ab.Err()
	}
	return r, nil
}

// prepareDetach decides a step of dropping Consumer id at leader time now,
// holding a drop fence lease in drops across chunked entries and preload
// retries until the caller releases drops.
func (c *streamCache) prepareDetach(id ids.ObjectID, loads *streamLoads, now time.Time, droppedStreams []ids.ObjectID, drops *[]dropLease) (run *runCoord, done bool, err error) {
	r, ok := c.newRun(loads, now, 0)
	if !ok {
		return nil, false, nil
	}
	def, found := r.con.decider.set.Consumer(id)
	if !found || slices.Contains(droppedStreams, def.Stream) {
		return r, true, nil
	}
	// Acquire before detach so a subsequent preload miss or fault still keeps
	// the Consumer fenced until the request ends.
	if !slices.ContainsFunc(*drops, func(h dropLease) bool { return h.id == id }) {
		*drops = append(*drops, dropLease{id: id, lease: r.con.decider.cons.sched(id).dropFence.Acquire()})
	}
	done, ab, ok := r.con.route.detach(id).Unwrap()
	if !ok {
		return nil, false, ab.Err()
	}
	if _, ab, ok := r.finish().Unwrap(); !ok {
		return nil, false, ab.Err()
	}
	return r, done, nil
}

// opRun dispatches each StreamOp to the owning decider in r.
type opRun struct {
	r      *runCoord
	ops    []commitrequest.StreamOp
	sender keyspace.Tenant
	step   kvstage.Step[struct{}]
}

func (o *opRun) set(s kvstage.Step[struct{}]) error {
	o.step = s
	return nil
}

func (o *opRun) VisitStreamEmit(op commitrequest.StreamEmit) error { return o.set(o.r.str.emit(op)) }

func (o *opRun) VisitStreamTruncate(op commitrequest.StreamTruncate) error {
	return o.set(o.r.str.truncate(op.Stream, op.Tenant, false))
}

func (o *opRun) VisitStreamPurgeTenant(op commitrequest.StreamPurgeTenant) error {
	if !defectOn(defectPurgeKeepsEvents) {
		return o.set(o.r.str.truncate(op.Stream, keyspace.ForTenant(op.TenantTypeID, op.Tenant), defectOn(defectPurgeKeepsConsumerState)))
	}
	return o.set(kvstage.Ready(struct{}{}))
}

func (o *opRun) VisitStreamExpire(op commitrequest.StreamExpire) error {
	if o.r.str.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return o.set(kvstage.Ready(struct{}{}))
	}
	stay, ab, ok := o.r.str.expire(o.r.str.stream(op.Stream), op.MaxAgeMicros, commitrequest.MaxExpiredEvents).Unwrap()
	if !ok {
		return o.set(ab.Into[struct{}]())
	}
	if at, stays := stay.Get(); stays && at <= ids.EpochMicros(math.MaxInt64).Sub(op.MaxAgeMicros) {
		o.r.leave(DeadlineMaxAge, at.Add(op.MaxAgeMicros))
	}
	return o.set(kvstage.Ready(struct{}{}))
}

func (o *opRun) VisitStreamPromote(op commitrequest.StreamPromote) error {
	if o.r.str.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return o.set(kvstage.Ready(struct{}{}))
	}
	return o.set(o.r.str.promote(o.r.str.stream(op.Stream), commitrequest.MaxPromotedEvents))
}

func (o *opRun) VisitStreamCancel(op commitrequest.StreamCancel) error {
	return o.set(o.r.str.cancel(op))
}

func (o *opRun) VisitStreamExtend(op commitrequest.StreamExtend) error {
	return o.set(o.r.str.extend(op))
}

func (o *opRun) VisitConsumerDeliver(op commitrequest.ConsumerDeliver) error {
	return o.set(o.r.con.deliver.deliver(op))
}

func (o *opRun) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	return o.set(o.r.con.settle.settle(op))
}

func (o *opRun) VisitConsumerExpire(op commitrequest.ConsumerExpire) error {
	return o.set(o.r.con.settle.expireConsumer(op))
}

func (o *opRun) VisitConsumerBackfill(op commitrequest.ConsumerBackfill) error {
	return o.set(o.r.con.seek.backfill(op))
}

func (o *opRun) VisitConsumerRedrive(op commitrequest.ConsumerRedrive) error {
	return o.set(o.r.con.dlq.redrive(op))
}

func (o *opRun) VisitConsumerDeleteDLQ(op commitrequest.ConsumerDeleteDLQ) error {
	return o.set(o.r.con.dlq.deleteDLQ(op))
}

func (o *opRun) VisitConsumerSeek(op commitrequest.ConsumerSeek) error {
	return o.set(o.r.con.seek.seek(op))
}

func (o *opRun) VisitConsumerInsertDLQ(op commitrequest.ConsumerInsertDLQ) error {
	return o.set(o.r.con.dlq.insertDLQ(op))
}

func (o *opRun) VisitScheduleFire(op commitrequest.ScheduleFire) error {
	return o.set(o.r.sch.fire(op))
}

func (o *opRun) VisitScheduleLiquidate(op commitrequest.ScheduleLiquidate) error {
	return o.set(o.r.sch.liquidate(op))
}

func (o *opRun) VisitOutboxEmit(op commitrequest.OutboxEmit) error {
	emitted, ab, ok := o.r.ob.Emit(op, o.sender).Unwrap()
	if !ok {
		return o.set(ab.Into[struct{}]())
	}
	o.r.str.emits = append(o.r.str.emits, emitted)
	return o.set(kvstage.Ready(struct{}{}))
}

func (o *opRun) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	return o.set(o.r.ob.Deliver(op))
}

func (o *opRun) VisitOutboxAck(op commitrequest.OutboxAck) error {
	return o.set(o.r.ob.Ack(op))
}

func (o *opRun) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	return o.set(o.r.ob.RetireDedup(op))
}

func (o *opRun) VisitOutboxClearPendingRetire(op commitrequest.OutboxClearPendingRetire) error {
	return o.set(o.r.ob.ClearPendingRetire(op))
}

func (o *opRun) VisitOutboxDiscard(op commitrequest.OutboxDiscard) error {
	return o.set(o.r.ob.Discard(op))
}

func (o *opRun) VisitOutboxDrop(op commitrequest.OutboxDrop) error {
	return o.set(o.r.ob.Drop(op))
}

func (o *opRun) VisitOutboxRecordCutoff(op commitrequest.OutboxRecordCutoff) error {
	return o.set(o.r.ob.RecordCutoff(op))
}

func (o *opRun) VisitOutboxSweep(op commitrequest.OutboxSweep) error {
	return o.set(o.r.ob.Sweep(op))
}

func (o *opRun) VisitTenantPurge(op commitrequest.TenantPurge) error {
	return o.set(o.r.tenantPurge(op, purgedStreams(o.ops, op)))
}
