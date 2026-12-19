package adjudicator

import (
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// fits reports whether size more bytes fit with used bytes in limit.
func fits(used, size, limit uint64) bool { return size <= limit && used <= limit-size }

// fitsLimit reports whether size bytes more fit in the limit, which used
// bytes fill: always when there is no limit.
func fitsLimit(used, size uint64, limit opt.Val[uint64]) bool {
	most, ok := limit.Get()
	return !ok || fits(used, size, most)
}

// visibleAt returns the visible_at of an event with the schedule sch that
// commits at the leader time of the run, and whether the event is scheduled:
// its visible_at is after the commit time. It fails with
// VALUE_OUT_OF_RANGE when the commit time plus the period of VISIBLE AFTER
// is after the end of the range of TIMESTAMP.
func (r *streamRun) visibleAt(sch commitrequest.Schedule) (ids.EpochMicros, bool, error) {
	switch sch.Kind {
	case commitrequest.ScheduleNone:
	case commitrequest.ScheduleAt:
		if sch.AtMicros > r.now {
			return sch.AtMicros, true, nil
		}
	case commitrequest.ScheduleAfter:
		if sch.AfterMicros > 0 {
			at, overflow := bits.Add64(uint64(r.now)^1<<63, uint64(sch.AfterMicros), 0)
			if overflow != 0 || ids.EpochMicros(at^1<<63) > sch.LatestMicros {
				return 0, false, dberr.New(reasons.ValueOutOfRange, "the commit time plus the period of VISIBLE AFTER is after the end of the range of TIMESTAMP, so the event has no visible_at")
			}
			return ids.EpochMicros(at ^ 1<<63), true, nil
		}
	}
	return r.now, false, nil
}

// limitsKind returns the kind of the object of the events whose limits are
// l, as the message and the metadata of an error name it.
func limitsKind(l commitrequest.StreamLimits) (kind, objectType string) {
	switch {
	case l.IsSchedule:
		return "schedule", "SCHEDULE"
	case l.IsQueue:
		return "queue", "QUEUE"
	}
	return "stream", "STREAM"
}

// emit adds the event of e, after it makes room for it within the limits of
// its stream. It fails with NAMED_EVENT_EXISTS when e has a name that a
// scheduled event of its tenant has, unless e ignores the conflict, with
// VALUE_OUT_OF_RANGE when its visible_at is outside the range of TIMESTAMP,
// with TENANT_QUOTA_EXCEEDED or BUFFER_FULL when a limit has no room and the
// stream rejects the event, and with VALUE_OUT_OF_RANGE when the stream has
// given every sequence number.
func (r *streamRun) emit(e commitrequest.StreamEmit) Step[struct{}] {
	s := r.stream(e.Stream)
	tenant := tenantOf(e.Event.HasTenant, e.Event.TenantTypeID, e.Event.Tenant)
	var initG PreloadGather
	if _, ab, ok := Gather(&initG, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&initG, r.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := Gather(&initG, r.tenant(s, tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if c, queue := queueOf(r.con.set, s.id); queue != e.Limits.IsQueue || c.Limits.IsSchedule != e.Limits.IsSchedule {
		return Fault[struct{}](fmt.Errorf("an EMIT to the stream %d says that it is a queue: %v, and a schedule: %v, and the catalog of the request says %v and %v", s.id, e.Limits.IsQueue, e.Limits.IsSchedule, queue, c.Limits.IsSchedule))
	}
	kind, objectType := limitsKind(e.Limits)
	//msgcheck:allow the type and the name of an object are allowed in an error
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, e.Name)}
	ev := e.Event
	if ev.HasName {
		key, err := streamkey.StreamSchedByNameKey(s.id, tenant, ev.Name)
		if err != nil {
			return Fault[struct{}](err)
		}
		v, ab, ok := r.kv.lookup(key).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		switch {
		case v.IsSome() && e.Schedule.IgnoreConflict:
			r.str.emits = append(r.str.emits, commitrequest.AssignedEmit{EventID: ev.EventID, Ignored: true})
			return Ready(struct{}{})
		case v.IsSome():
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return Fault[struct{}](dberr.New(reasons.NamedEventExists, fmt.Sprintf("the tenant has a scheduled event with the same name in the %s %s, so the event is not emitted; write ON CONFLICT IGNORE to emit no event then", kind, e.Name), meta...))
		}
	}
	visibleAt, scheduled, err := r.visibleAt(e.Schedule)
	if err != nil {
		return Fault[struct{}](err)
	}
	size, lim := ev.Size(), e.Limits
	ignore := defectOn(defectIgnoresMaxSize)
	tenantBytes := func() uint64 { _, b := t.stats.Events(); return b }
	if most, ok := lim.MaxSizePerTenant.Get(); !ignore && ok && tenant.HasTenant() && !fits(tenantBytes(), size, most) {
		for lim.DropOldest && t.stats.VisibleCount > 0 && !fits(tenantBytes(), size, most) {
			if _, ab, ok := r.removeOldest(s, t).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			r.str.dropped = true
		}
		if !fits(tenantBytes(), size, most) {
			testport.Scene(sceneTenantQuotaRejected)
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return Fault[struct{}](dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the tenant has %d bytes of events in the %s %s, and an event of %d bytes would pass the max_size_per_tenant of %d bytes", tenantBytes(), kind, e.Name, size, most), meta...))
		}
	}
	shardBytes := func() uint64 { _, b := s.shard.Events(); return b }
	if most, ok := lim.MaxSize.Get(); !ignore && ok && !fits(shardBytes(), size, most) {
		for lim.DropOldest && s.shard.VisibleCount > 0 && !fits(shardBytes(), size, most) {
			u, _, step := r.oldestTenant(s)
			found, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if !found {
				return Fault[struct{}](fmt.Errorf("stream %d has %d visible events on the shard, and no oldest visible event of a tenant", s.id, s.shard.VisibleCount))
			}
			if _, ab, ok := r.removeOldest(s, u).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			r.str.dropped = true
		}
		if !fits(shardBytes(), size, most) {
			testport.Scene(sceneStreamFullRejected)
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return Fault[struct{}](dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard, and an event of %d bytes would pass its max_size of %d bytes", kind, e.Name, shardBytes(), size, most), meta...))
		}
	}
	if e.TickAtCommit {
		ev.ScheduledAt = int64(r.now)
	}
	wasLive := t.live()
	ref, err := r.place(s, &ev, r.now, visibleAt)
	if err != nil {
		return Fault[struct{}](err)
	}
	seq := ev.Seq
	if scheduled {
		after := ids.DurationMicros(0)
		if e.Schedule.Kind == commitrequest.ScheduleAfter {
			after = e.Schedule.AfterMicros
		}
		sched := streamkey.StreamScheduled{
			StreamEventRef: ref, Seq: seq, EmittedAt: r.now, VisibleAt: visibleAt, AfterMicros: after, Token: e.Schedule.Token,
			Name: optionalOf(ev.HasName, ev.Name), OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey),
		}
		if err := r.addScheduled(s, t, ev.EventID, sched); err != nil {
			return Fault[struct{}](err)
		}
	} else {
		visible := streamkey.StreamByVisibleAtValue{
			StreamEventRef: ref, EmittedAt: r.now, EventID: ev.EventID,
			OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey),
		}
		if _, ab, ok := r.becomeVisible(s, t, seq, visibleAt, visible).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		r.leaveExpiry(lim, visibleAt)
	}
	r.added(s, t, wasLive, ref.Pos)
	assigned := commitrequest.AssignedEmit{EventID: ev.EventID, Seq: seq, EmittedAt: r.at, VisibleAt: r.at}
	if scheduled {
		assigned.VisibleAt = visibleAt.Time().In(r.at.Location())
	}
	if e.Schedule.Kind != commitrequest.ScheduleNone {
		if assigned.Receipt, err = streamkey.EncodeReceipt(streamkey.Receipt{
			Kind: streamkey.ReceiptScheduled, ObjectID: s.id, EventID: ev.EventID, Token: e.Schedule.Token, Tenant: tenant,
		}); err != nil {
			return Fault[struct{}](err)
		}
	}
	r.str.emits = append(r.str.emits, assigned)
	if ev.Trigger == logentry.TickManual && defectOn(defectRedriveOrManualBlocks) {
		if _, ab, ok := r.blockingTick(s.id, ev.EventID, seq).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	return Ready(struct{}{})
}

// place gives ev, an event of s, the next sequence number of s, the
// emitted_at emittedAt, and the visible_at visibleAt, and adds it to the
// events of the entry at the next position of the stream layer. It returns
// the position and the size of the event. It fails with VALUE_OUT_OF_RANGE
// when s has given every sequence number.
func (r *streamRun) place(s *runStream, ev *logentry.StreamEvent, emittedAt, visibleAt ids.EpochMicros) (streamkey.StreamEventRef, error) {
	seq := s.shard.NextSeq
	if seq > 1 && defectOn(defectSeqNotMonotonic) {
		seq--
	}
	if seq == math.MaxUint64 {
		return streamkey.StreamEventRef{}, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the stream has given every sequence number up to the limit of %d on the shard, so it takes no more events", uint64(math.MaxUint64)))
	}
	if s.end == math.MaxUint64 {
		return streamkey.StreamEventRef{}, fmt.Errorf("stream %d has given every position of the stream layer", s.id)
	}
	ev.Seq, ev.EmittedAt, ev.VisibleAt = seq, int64(emittedAt), int64(visibleAt)
	record, err := logentry.EncodeStreamEvent(*ev)
	if err != nil {
		return streamkey.StreamEventRef{}, err
	}
	pos := s.end
	s.end++
	s.events = append(s.events, record)
	s.emitted++
	s.shard.NextSeq = seq + 1
	s.shardDirty = true
	return streamkey.StreamEventRef{Pos: pos, Size: uint32(ev.Size())}, nil
}

// added records that t, a tenant of s, got an event at the position pos:
// the lowest position of t when t had no live event before, as wasLive
// says, and the counts of t.
func (r *streamRun) added(s *runStream, t *runTenant, wasLive bool, pos uint64) {
	if !wasLive {
		t.has, t.stats.MinLivePos = true, pos
		r.kv.put(minPosKey(s, t), t.part, false)
	}
	r.putStats(t)
}

// cancel deletes the scheduled event that c names. It fails with
// RECEIPT_INVALID when the tenant of c has no such scheduled event, or the
// token of c is not the token of its receipt.
func (r *streamRun) cancel(c commitrequest.StreamCancel) Step[struct{}] {
	s := r.stream(c.Stream)
	var initG PreloadGather
	if _, ab, ok := Gather(&initG, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := Gather(&initG, r.tenant(s, c.Tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	sev, ab, ok := r.scheduledEvent(s, t, c.EventID).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	ev, found := sev.Get()
	switch {
	case !found && defectOn(defectCancelAfterVisible):
		return Ready(struct{}{})
	case !found || ev.Token != c.Token:
		return Fault[struct{}](dberr.New(reasons.ReceiptInvalid, "the receipt names no scheduled event of the stream: the event became visible, was canceled or deleted, or the receipt is not a receipt of a scheduled event"))
	}
	if _, ab, ok := r.unschedule(s, t, c.EventID, ev).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if defectOn(defectCancelMakesVisible) {
		byVisible := streamkey.StreamByVisibleAtValue{
			StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, EventID: c.EventID,
			OrderingKey: ev.OrderingKey,
		}
		if _, ab, ok := r.addVisible(s, t, ev.Seq, ev.VisibleAt, byVisible).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		r.putStats(t)
		return Ready(struct{}{})
	}
	s.deleted = append(s.deleted, ev.Pos)
	r.gone(s, t, ev.Pos)
	return Ready(struct{}{})
}

// extend moves the visible_at of the scheduled event that e names to the
// leader time plus the period of its VISIBLE AFTER. It fails with
// RECEIPT_INVALID when the tenant of e has no such scheduled event, the
// token of e is not the token of its receipt, or the event came from VISIBLE
// AT, and with VALUE_OUT_OF_RANGE when the new visible_at is after the end
// of the range of TIMESTAMP.
func (r *streamRun) extend(e commitrequest.StreamExtend) Step[struct{}] {
	s := r.stream(e.Stream)
	var initG PreloadGather
	if _, ab, ok := Gather(&initG, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := Gather(&initG, r.tenant(s, e.Tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	sev, ab, ok := r.scheduledEvent(s, t, e.EventID).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	ev, found := sev.Get()
	if !found || ev.Token != e.Token || ev.AfterMicros <= 0 {
		return Fault[struct{}](dberr.New(reasons.ReceiptInvalid, "the receipt names no scheduled event of VISIBLE AFTER of the stream: the event became visible, was canceled or deleted, came from VISIBLE AT, or the receipt is not a receipt of a scheduled event"))
	}
	at, overflow := bits.Add64(uint64(r.now)^1<<63, uint64(ev.AfterMicros), 0)
	if overflow != 0 || ids.EpochMicros(at^1<<63) > e.LatestMicros {
		return Fault[struct{}](dberr.New(reasons.ValueOutOfRange, "the time of the extension plus the period of VISIBLE AFTER is after the end of the range of TIMESTAMP, so the event has no visible_at"))
	}
	if _, ab, ok := r.unschedule(s, t, e.EventID, ev).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	ev.VisibleAt = ids.EpochMicros(at ^ 1<<63)
	if err := r.addScheduled(s, t, e.EventID, ev); err != nil {
		return Fault[struct{}](err)
	}
	r.putStats(t)
	return Ready(struct{}{})
}

// truncate deletes the events of the tenant of s, and every key of its
// range. It keeps the next sequence number of s. With keepConsumers, it
// keeps the state of the Consumers for the tenant.
func (r *streamRun) truncate(id logentry.StreamID, tenant keyspace.Tenant, keepConsumers bool) Step[struct{}] {
	s := r.stream(id)
	var initG PreloadGather
	if _, ab, ok := Gather(&initG, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := Gather(&initG, r.tenant(s, tenant))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if !keepConsumers {
		if _, ab, ok := r.truncateConsumers(s, t).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if t.has {
		st := t.stats
		if s.shard.VisibleCount < st.VisibleCount || s.shard.VisibleBytes < st.VisibleBytes || s.shard.ScheduledCount < st.ScheduledCount || s.shard.ScheduledBytes < st.ScheduledBytes {
			return Fault[struct{}](fmt.Errorf("stream %d has fewer events on the shard than a tenant has", s.id))
		}
		s.shard.VisibleCount -= st.VisibleCount
		s.shard.VisibleBytes -= st.VisibleBytes
		s.shard.ScheduledCount -= st.ScheduledCount
		s.shard.ScheduledBytes -= st.ScheduledBytes
		s.shardDirty = true
		// The events of a Queue wait in the Queue, with no key among the
		// oldest visible events.
		if _, queue := queueOf(r.con.set, s.id); st.VisibleCount > 0 && !queue {
			r.dropAge(s, t)
		}
		if st.ScheduledCount > 0 {
			r.dropSched(s, t)
		}
		r.kv.del(minPosKey(s, t))
	}
	r.kv.unstage(t.keys)
	t.keys = nil
	for _, w := range []*kvcache.Window{t.byVisible(), t.bySeq(), t.schedByTime(), t.schedBySeq()} {
		w.Truncate()
	}
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, streamkey.StreamTenantStats{}, true
	r.kv.truncateRange(t.eventKeys.Span())
	return Ready(struct{}{})
}
