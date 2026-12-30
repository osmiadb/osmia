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
	"github.com/osmiadb/osmia/internal/environment/clock"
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

var (
	_ outboxstage.HoldTarget    = (*streamHoldTarget)(nil)
	_ outboxstage.DeliverTarget = (*streamOutboxTarget)(nil)
)

// streamHoldTarget adapts the pause and receiver-fence policy of a run to
// outboxstage.HoldTarget without carrying delivery callbacks.
//
//exhaustruct:enforce
type streamHoldTarget struct {
	outboxPaused     func() bool
	backgroundPaused func() bool
	receiverFenced   func(dst keyspace.Tenant) bool
}

func (t *streamHoldTarget) OutboxPaused() bool     { return t.outboxPaused() }
func (t *streamHoldTarget) BackgroundPaused() bool { return t.backgroundPaused() }
func (t *streamHoldTarget) ReceiverFenced(dst keyspace.Tenant) bool {
	return t.receiverFenced(dst)
}

// streamOutboxTarget adapts Stream/Queue capacity and append operations to
// outboxstage.DeliverTarget with the pause and fence policy of the run.
//
//exhaustruct:enforce
type streamOutboxTarget struct {
	streamHoldTarget
	checkCapacity   func(id logentry.StreamID, queue bool, tn keyspace.Tenant, check outboxstage.TargetCheck) kvstage.Step[outboxstage.TargetRoom]
	appendDelivered func(id logentry.StreamID, queue bool, tn keyspace.Tenant, item outboxstage.DeliveredEvent) kvstage.Step[struct{}]
}

func (*streamOutboxTarget) WantTarget(loads *kvstage.Loads, id logentry.StreamID, tn keyspace.Tenant) {
	loads.WantPoint(streamkey.StreamShardStatsKey(id))
	loads.WantPoint(streamkey.StreamEndKey(id))
	if key, err := streamkey.StreamTenantStatsKey(id, tn); err == nil {
		loads.WantPoint(key)
	}
}

func (t *streamOutboxTarget) CheckCapacity(id logentry.StreamID, queue bool, tn keyspace.Tenant, check outboxstage.TargetCheck) kvstage.Step[outboxstage.TargetRoom] {
	return t.checkCapacity(id, queue, tn, check)
}

func (t *streamOutboxTarget) AppendDelivered(id logentry.StreamID, queue bool, tn keyspace.Tenant, item outboxstage.DeliveredEvent) kvstage.Step[struct{}] {
	return t.appendDelivered(id, queue, tn, item)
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
//   - str decides Stream/Queue state (including outbox delivery capacity and append).
//   - con bundles the Consumer domain units and run fence transition state.
//   - sch decides automatic Schedule firing and liquidation state.
//   - ob decides EMIT ASYNC INTO outbox and inbox/retired dedup state.
type runCoord struct {
	kv        *kvstage.Stage
	stamp     ids.Stamp
	now       ids.EpochMicros
	deletable ids.EpochMicros
	at        time.Time
	sched     TransitionSchedule

	str *streamDecider
	con *consumerUnits
	sch *scheduleDecider
	ob  *outboxstage.Decider
}

// noStreamRun is the run of a request with no StreamOps. It writes nothing.
var noStreamRun runCoord

// leave records that the operation of the run left a deadline of kind at at.
// Wall-clock transitions route to NextDue.Date; age-deletion deadlines route
// to NextDue.DeleteDate so callers wait via WaitFor instead of spinning while
// D lags W.
func (r *runCoord) leave(kind DeadlineKind, at ids.EpochMicros) {
	switch kind {
	case DeadlineScheduled, DeadlineRedelivery, DeadlineScheduleFire:
		r.sched.NextDue = r.sched.NextDue.Merge(commitrequest.NextDue{Date: opt.Some(at)})
	case DeadlineMaxAge, DeadlineDLQAge, DeadlineCompletedAge:
		r.sched.NextDue = r.sched.NextDue.Merge(commitrequest.NextDue{DeleteDate: opt.Some(at)})
	case DeadlineAckWait, deadlineKinds:
		panic(fmt.Sprintf("adjudicator: leave called with unexpected deadline kind %s", kind))
	}
}

// leaveSizeDue records immediate wall-clock work left by a size-limit eviction.
func (r *runCoord) leaveSizeDue(at ids.EpochMicros) {
	r.sched.NextDue = r.sched.NextDue.Merge(commitrequest.NextDue{Date: opt.Some(at)})
}

// leaveMono records that the operation of the run left an ack_wait end at at
// on clock.Mono.
func (r *runCoord) leaveMono(at clock.Mono) {
	r.sched.NextDue = r.sched.NextDue.Merge(commitrequest.NextDue{Mono: opt.Some(at)})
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

func (r *runCoord) nextDue() commitrequest.NextDue { return r.sched.NextDue }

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

// resolveSet returns the ConsumerSet for the catalog version named by loads,
// adopting loads.set when ready or flagging loads.needSet when preload must
// fetch it.
func (c *streamCache) resolveSet(loads *streamLoads) (ConsumerSet, bool) {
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
	return set, true
}

// newRun returns a runCoord on the state after the last entry at entryTime et
// and age-deletion cutoff deletable, with the ConsumerSet of the catalog
// version that loads names. ok is false when the cache does not hold that set;
// loads then asks preload for it.
func (c *streamCache) newRun(loads *streamLoads, et entryTime, deletable ids.EpochMicros, nextLSN logentry.LSN) (*runCoord, bool) {
	set, ok := c.resolveSet(loads)
	if !ok {
		return nil, false
	}
	stamp := et.stamp
	at := et.date.Time()
	epochNow := et.date
	var kvLoads *kvstage.Loads
	if loads != nil {
		kvLoads = loads.kv
	}
	stage := c.cache.NewStage(kvLoads)
	r := &runCoord{
		kv:        stage,
		stamp:     stamp,
		now:       epochNow,
		deletable: deletable,
		at:        at,
	}
	str := &streamDecider{
		kv:          stage,
		stamp:       stamp,
		now:         epochNow,
		deletable:   deletable,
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
		kv:        stage,
		cons:      &c.cons,
		stamp:     stamp,
		now:       epochNow,
		deletable: deletable,
		monoCheck: et.monoCheck,
		monoStart: et.monoStart,
		set:       set,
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
		leave:        r.leave,
		leaveSizeDue: r.leaveSizeDue,
		leaveMono:    r.leaveMono,
		setMore:      r.setMore,
		fence:        fenceState,
		consMap:      map[ids.ObjectID]*runConsumer{},
		consList:     nil,
		scanned:      0,
	}
	holds := &consumerHolds{core: con}
	comp := &consumerCompleted{core: con, diskFull: c.diskFull}
	dlq := &consumerDLQ{core: con, holds: holds, comp: comp}
	fence := &consumerFencer{core: con, state: fenceState}
	seek := &consumerSeeker{core: con, holds: holds}
	route := &consumerRouter{core: con, holds: holds, comp: comp}
	settle := &consumerSettler{core: con, holds: holds, dlq: dlq, comp: comp}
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
	r.ob = outboxstage.NewDecider(&c.outbox, stage, &streamOutboxTarget{
		outboxPaused:     set.OutboxPaused,
		backgroundPaused: set.BackgroundPaused,
		receiverFenced:   fenceState.fenced,
		checkCapacity:    r.str.CheckCapacity,
		appendDelivered:  r.str.AppendDelivered,
	}, nextLSN, stamp, at)
	return r, true
}

// heldDelivery returns the outcomes of an OutboxDeliver held back by PAUSE
// OUTBOX or a fence of its receiver before promoting or expiring anything.
func (c *streamCache) heldDelivery(ops []commitrequest.StreamOp, loads *streamLoads) (outcomes []commitrequest.OutboxDeliverOutcome, held, retry bool, err error) {
	if len(ops) != 1 {
		return nil, false, false, nil
	}
	if _, ok := ops[0].(commitrequest.OutboxDeliver); !ok {
		return nil, false, false, nil
	}
	set, ok := c.resolveSet(loads)
	if !ok {
		return nil, false, true, nil
	}
	outcomes, held, err = outboxstage.HeldDelivery(ops, &streamHoldTarget{
		outboxPaused:     set.OutboxPaused,
		backgroundPaused: set.BackgroundPaused,
		receiverFenced:   c.cons.fenced,
	})
	return outcomes, held, false, err
}

// hasDueScheduled reports whether any stream in loads has a scheduled event
// due at et.date. ok is false when the cache no longer holds a stream's
// scheduled head window or catalog version.
func (c *streamCache) hasDueScheduled(loads *streamLoads, et entryTime) (due, ok bool, err error) {
	if loads == nil || len(loads.streams) == 0 {
		return false, true, nil
	}
	r, ok := c.newRun(loads, et, et.date, 0)
	if !ok {
		return false, false, nil
	}
	if r.str.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return false, true, nil
	}
	for _, id := range loads.streams {
		s := r.str.stream(id)
		fkv, ab, ok := r.str.kv.First(s.scheds).Unwrap()
		if !ok {
			if ab.IsFault() {
				return false, false, ab.Err()
			}
			return false, false, nil
		}
		kv, found := fkv.Get()
		if !found {
			continue
		}
		_, at, _, err := streamkey.DecodeStreamShardSchedKey(kv.Key)
		if err != nil {
			return false, false, fmt.Errorf("stream %d: %w", s.id, err)
		}
		if r.str.due(at) {
			return true, true, nil
		}
	}
	return false, true, nil
}

// prepare decides ops at entryTime et and age-deletion cutoff deletable
// without modifying the cache. It returns (nil, nil) when more state must be
// preloaded.
func (c *streamCache) prepare(ops []commitrequest.StreamOp, loads *streamLoads, et entryTime, deletable ids.EpochMicros, fence fenceStep, ob outboxStep) (*runCoord, error) {
	if len(ops) == 0 && !fence.out.Writes() {
		return &noStreamRun, nil
	}
	if loads == nil {
		return nil, errors.New("a request that changes the fence of its tenant has no reads of the state of the Streams")
	}
	r, ok := c.newRun(loads, et, deletable, ob.next)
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

// prepareDetach decides a step of dropping Consumer id at entryTime et,
// holding a drop fence lease in drops across chunked entries and preload
// retries until the caller releases drops.
func (c *streamCache) prepareDetach(id ids.ObjectID, loads *streamLoads, et entryTime, droppedStreams []ids.ObjectID, drops *[]dropLease) (run *runCoord, done bool, err error) {
	r, ok := c.newRun(loads, et, et.date, 0)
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
