package adjudicator

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The scenes of the test-only build that the decisions of the Streams count:
// an EMIT that a limit rejects, and an entry that deletes the oldest events
// to make room for an event, or the events that are too old.
const (
	sceneStreamFullRejected  = "stream_full_rejected"
	sceneTenantQuotaRejected = "stream_tenant_quota_rejected"
	sceneDropOldest          = "stream_drop_oldest"
	sceneMaxAgeExpired       = "stream_max_age_expired"
)

// tenantOf returns the Tenant of a tenant type ID and a tenant ID that a
// request gives.
func tenantOf(has bool, typeID uint64, id string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(typeID, id)
	}
	return keyspace.NoTenant()
}

// streamEndValue returns the value of the key of the end of a stream that
// the State Machine writes: the end as 8 bytes, big endian.
func streamEndValue(end uint64) []byte { return binary.BigEndian.AppendUint64(nil, end) }

// decodeStreamEnd returns the end of a stream from the value of its key.
// The positions that the State Machine retired can follow the 8 bytes of
// the end. A stream with no key has the end 0.
func decodeStreamEnd(value []byte) (uint64, error) {
	if value == nil {
		return 0, nil
	}
	if len(value) < 8 {
		return 0, fmt.Errorf("the end of a stream has %d bytes, and an end has at least 8", len(value))
	}
	return binary.BigEndian.Uint64(value), nil
}

// streamKinds are the kinds of the keys of the state of the Streams that the
// Adjudicator keeps.
var streamKinds = []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd, keys.ConsumerState, keys.ScheduleState,
	keys.OutboxMeta, keys.OutboxPayload, keys.InboxDedup, keys.RetiredDedup}

// touchesStreams reports whether m writes the state of the Streams that the
// Adjudicator keeps: a key of the kinds of streamKinds, or a stream of the
// Stream layer.
func touchesStreams(m logentry.Mutation) bool {
	streamKind := func(key []byte) bool {
		k, ok := keys.KindOf(key)
		return ok && slices.Contains(streamKinds, k)
	}
	switch m := m.(type) {
	case logentry.TablePut:
		return streamKind(m.Key)
	case logentry.TableDelete:
		return streamKind(m.Key)
	case logentry.TableDeleteRange:
		for _, k := range streamKinds {
			if bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
				return true
			}
		}
	case logentry.StreamAppend, logentry.StreamDelete:
		return true
	}
	return false
}

// opStream returns the Stream of the operation op.
func opStream(op commitrequest.StreamOp) logentry.StreamID {
	switch op := op.(type) {
	case commitrequest.StreamEmit:
		return op.Stream
	case commitrequest.StreamTruncate:
		return op.Stream
	case commitrequest.StreamPurgeTenant:
		return op.Stream
	case commitrequest.StreamExpire:
		return op.Stream
	case commitrequest.StreamPromote:
		return op.Stream
	case commitrequest.StreamCancel:
		return op.Stream
	case commitrequest.StreamExtend:
		return op.Stream
	case commitrequest.ConsumerDeliver:
		return op.Stream
	case commitrequest.ConsumerSettle:
		return op.Stream
	case commitrequest.ConsumerExpire:
		return op.Stream
	case commitrequest.ConsumerBackfill:
		return op.Stream
	case commitrequest.ConsumerRedrive:
		return op.Stream
	case commitrequest.ConsumerDeleteDLQ:
		return op.Stream
	case commitrequest.ConsumerSeek:
		return op.Stream
	case commitrequest.ConsumerInsertDLQ:
		return op.Stream
	case commitrequest.ScheduleFire:
		return logentry.StreamID(op.Schedule)
	case commitrequest.ScheduleLiquidate:
		return logentry.StreamID(op.Schedule)
	case commitrequest.OutboxDeliver:
		return logentry.StreamID(op.Group.Target)
	}
	return 0
}

// consumerOp returns the Consumer of an operation that runs alone in its
// request: ConsumerDeliver, ConsumerExpire, ConsumerBackfill, and the
// Schedule of ScheduleFire.
func consumerOp(op commitrequest.StreamOp) (uint64, bool) {
	switch op := op.(type) {
	case commitrequest.ConsumerDeliver:
		return op.Consumer, true
	case commitrequest.ConsumerExpire:
		return op.Consumer, true
	case commitrequest.ConsumerBackfill:
		return op.Consumer, true
	case commitrequest.ScheduleFire:
		return op.Schedule, true
	}
	return 0, false
}

// referencedStreams returns the Streams that req references, in increasing
// order: the Stream of each operation of its StreamOps, and the Stream of
// each of its reads that begins in the keys of the events of a Stream.
func referencedStreams(req commitrequest.Request) []logentry.StreamID {
	var out []logentry.StreamID
	for _, op := range req.StreamOps {
		if id := opStream(op); id != 0 {
			out = append(out, id)
		}
	}
	for _, r := range req.Reads {
		if kind, id, ok := keyspace.GroupID(r.Lower); ok && kind == keys.StreamEvent && id != 0 {
			out = append(out, logentry.StreamID(id))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// checkStreamOps fails when a request has StreamOps that the Adjudicator
// cannot decide, or references the Streams that streams names while the
// Adjudicator has no reader of the state that it does not hold: an
// operation names no stream, an event is too large to count, an event or a
// tenant has a tenant ID that a key cannot hold, two events of one stream
// have different limits, a limit is not more than 0, an event has a name
// with no Schedule or an empty name, a Schedule has a kind with no meaning,
// or a mutation of the request also writes the state of the Streams.
func checkStreamOps(req commitrequest.Request, streams []logentry.StreamID, readPoint commitrequest.ReadChunk, readRange commitrequest.ReadRange) error {
	if (len(streams) > 0 || slices.ContainsFunc(req.StreamOps, usesOutbox)) && (readPoint == nil || readRange == nil) {
		return fmt.Errorf("commit request references %d streams or the outbox, but the Adjudicator has no ReadChunk or ReadRange reader", len(streams))
	}
	if len(req.StreamOps) == 0 {
		return nil
	}
	liquidations := !slices.ContainsFunc(req.StreamOps, func(op commitrequest.StreamOp) bool {
		_, ok := op.(commitrequest.ScheduleLiquidate)
		return !ok
	})
	for i, m := range req.Mutations {
		if touchesStreams(m) && (!liquidations || !req.ChangesCatalog) {
			return fmt.Errorf("commit request has %d stream operations, and its mutation %d writes the state of the streams too", len(req.StreamOps), i)
		}
	}
	type limitsOf struct {
		stream logentry.StreamID
		limits commitrequest.StreamLimits
	}
	var seen []limitsOf
	for i, op := range req.StreamOps {
		if p, ok := op.(commitrequest.TenantPurge); ok {
			if err := checkTenantPurge(p); err != nil {
				return fmt.Errorf("stream operation %d of %d %w", i, len(req.StreamOps), err)
			}
			continue
		}
		if isOutboxOp(op) {
			if outboxAlone(op) && (len(req.StreamOps) > 1 || len(req.Mutations) > 0 || len(req.Marks) > 0) {
				return fmt.Errorf("stream operation %d of %d is a %T, which runs alone in its request", i, len(req.StreamOps), op)
			}
			if err := checkOutboxOp(op); err != nil {
				return fmt.Errorf("stream operation %d of %d %w", i, len(req.StreamOps), err)
			}
			continue
		}
		stream, tenant := opStream(op), keyspace.NoTenant()
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			tenant = tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			if err := checkEmit(op); err != nil {
				return fmt.Errorf("stream operation %d of %d emits to stream %d, %w", i, len(req.StreamOps), stream, err)
			}
			j := slices.IndexFunc(seen, func(s limitsOf) bool { return s.stream == stream })
			switch {
			case j < 0:
				seen = append(seen, limitsOf{stream, op.Limits})
			case seen[j].limits != op.Limits:
				return fmt.Errorf("stream operation %d of %d emits to stream %d with limits that differ from those of an earlier emit to it", i, len(req.StreamOps), stream)
			}
		case commitrequest.StreamTruncate:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.StreamPurgeTenant:
			tenant = keyspace.ForTenant(op.TenantTypeID, op.Tenant)
		case commitrequest.StreamExpire:
			if op.MaxAgeMicros <= 0 {
				return fmt.Errorf("stream operation %d of %d expires the events of stream %d with a max_age that is not more than 0", i, len(req.StreamOps), stream)
			}
		case commitrequest.StreamPromote:
		case commitrequest.StreamCancel:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.StreamExtend:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerDeliver:
			if op.Max <= 0 || op.Max > commitrequest.MaxDeliveredEvents {
				return fmt.Errorf("stream operation %d of %d delivers %d events, and a delivery takes 1 to %d", i, len(req.StreamOps), op.Max, commitrequest.MaxDeliveredEvents)
			}
			if op.HasTenant {
				tenant = keyspace.ForTenant(op.TenantTypeID, op.Tenant)
			}
		case commitrequest.ConsumerSettle:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			if op.Action < commitrequest.SettleAck || op.Action > commitrequest.SettleDefer {
				return fmt.Errorf("stream operation %d of %d settles with the action %d, which has no meaning", i, len(req.StreamOps), op.Action)
			}
			delayed := op.Action == commitrequest.SettleNak || op.Action == commitrequest.SettleDefer
			if op.HasDelay && (!delayed || op.DelayMicros < 0 || op.DelayMicros > commitrequest.MaxNakDelayMicros) {
				return fmt.Errorf("stream operation %d of %d settles with a delay that a NAK or a DEFER cannot have", i, len(req.StreamOps))
			}
			if op.Action == commitrequest.SettleDefer && !op.HasDelay {
				return fmt.Errorf("stream operation %d of %d defers with no delay", i, len(req.StreamOps))
			}
		case commitrequest.ConsumerExpire, commitrequest.ConsumerBackfill:
		case commitrequest.ConsumerRedrive:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerDeleteDLQ:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerSeek:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			if op.To < commitrequest.SeekEarliest || op.To > commitrequest.SeekSeq {
				return fmt.Errorf("stream operation %d of %d seeks to the place %d, which has no meaning", i, len(req.StreamOps), op.To)
			}
		case commitrequest.ConsumerInsertDLQ:
			tenant = tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			switch {
			case op.Reason < keyspace.DeadLetterMaxDeliver || op.Reason > keyspace.DeadLetterMaxDefer:
				return fmt.Errorf("stream operation %d of %d puts an event in a DLQ with the reason %d, which has no meaning", i, len(req.StreamOps), op.Reason)
			case op.Event.Size() > math.MaxUint32:
				return fmt.Errorf("stream operation %d of %d puts an event of %d bytes in a DLQ, more than %d", i, len(req.StreamOps), op.Event.Size(), uint64(math.MaxUint32))
			}
		case commitrequest.ScheduleFire:
		case commitrequest.ScheduleLiquidate:
			if !req.ChangesCatalog {
				return fmt.Errorf("stream operation %d of %d counts the skipped times of a schedule in a request that does not change the catalog", i, len(req.StreamOps))
			}
		default:
			return fmt.Errorf("stream operation %d of %d has the type %T, and the operations are the types StreamEmit, StreamTruncate, StreamPurgeTenant, StreamExpire, StreamPromote, StreamCancel, StreamExtend, ConsumerDeliver, ConsumerSettle, ConsumerExpire, ConsumerBackfill, ConsumerRedrive, ConsumerDeleteDLQ, ConsumerSeek, ConsumerInsertDLQ, ScheduleFire, ScheduleLiquidate, TenantPurge, and the operations of EMIT ASYNC INTO", i, len(req.StreamOps), op)
		}
		if _, alone := consumerOp(op); alone && (len(req.StreamOps) > 1 || len(req.Mutations) > 0 || len(req.Marks) > 0) {
			return fmt.Errorf("stream operation %d of %d is a %T, which runs alone in its request", i, len(req.StreamOps), op)
		}
		if stream == 0 {
			return fmt.Errorf("stream operation %d of %d names the stream 0, which is no stream", i, len(req.StreamOps))
		}
		if id, ok := tenant.ID(); ok && id == "" {
			return fmt.Errorf("stream operation %d of %d has an empty tenant ID", i, len(req.StreamOps))
		}
		if _, err := keyspace.StreamTenantStatsKey(uint64(stream), tenant); err != nil {
			return fmt.Errorf("stream operation %d of %d: %w", i, len(req.StreamOps), err)
		}
	}
	return nil
}

// checkEmit fails when the StreamEmit e cannot be decided.
func checkEmit(e commitrequest.StreamEmit) error {
	l, s := e.Limits, e.Schedule
	switch {
	case (l.HasMaxAge && l.MaxAgeMicros <= 0) || (l.HasMaxSize && l.MaxSize == 0) || (l.HasMaxSizePerTenant && l.MaxSizePerTenant == 0):
		return errors.New("which has a limit that is not more than 0")
	case l.IsQueue && (l.HasMaxAge || l.DropOldest):
		return errors.New("which is a queue with max_age or DROP_OLDEST")
	case l.IsSchedule && !l.IsQueue:
		return errors.New("which is a schedule and not a queue")
	case l.IsSchedule != e.Event.HasTick:
		return fmt.Errorf("an event that is a tick: %v, to a stream that is a schedule: %v", e.Event.HasTick, l.IsSchedule)
	case e.TickAtCommit && !e.Event.HasTick:
		return errors.New("an event that takes the commit time as its scheduled time, and is no tick")
	case l.IsSchedule && (e.Event.HasTenant || e.Event.HasOrderingKey || e.Event.HasName || len(e.Event.Headers) > 0 || len(e.Event.Payload) > 0 || s.Kind != commitrequest.ScheduleNone):
		return errors.New("a tick with a tenant, an ordering key, a name, headers, columns, or a schedule")
	case e.Event.Size() > math.MaxUint32:
		return fmt.Errorf("an event of %d bytes, more than %d", e.Event.Size(), uint64(math.MaxUint32))
	case s.Kind > commitrequest.ScheduleAfter:
		return fmt.Errorf("an event with a schedule of the kind %d, which has no meaning", s.Kind)
	case e.Event.HasName && s.Kind == commitrequest.ScheduleNone:
		return errors.New("an event with a name and no schedule")
	case e.Event.HasName && e.Event.Name == "":
		return errors.New("an event with an empty name")
	case s.IgnoreConflict && !e.Event.HasName:
		return errors.New("an event that ignores a conflict of names and has no name")
	}
	return nil
}

// initialWants returns what the decision of the request req, which
// references the Streams streams, needs at first: the next scheduled events
// of each Stream, the counts and the end of each stream of an operation, the
// counts of each tenant, the oldest visible events where a limit can delete
// them, and the scheduled events that a name or a CANCEL names.
func initialWants(req commitrequest.Request, streams []logentry.StreamID) *streamLoads {
	if dropped, _ := droppedConsumers(req.Mutations); len(streams) == 0 && len(dropped) == 0 && !req.FenceTransition.Changes() &&
		!slices.ContainsFunc(req.StreamOps, usesOutbox) {
		return nil
	}
	l := newStreamLoads()
	l.streams = streams
	for _, id := range streams {
		l.wantWindow(keyspace.StreamShardSchedSpan(uint64(id)), streamWindow)
	}
	wantTenant := func(s uint64, tenant keyspace.Tenant) {
		l.wantPoint(keyspace.StreamShardStatsKey(s))
		if key, err := keyspace.StreamTenantStatsKey(s, tenant); err == nil {
			l.wantPoint(key)
		}
	}
	for _, op := range req.StreamOps {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			s, tenant := uint64(op.Stream), tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			wantTenant(s, tenant)
			l.wantPoint(keyspace.StreamEndKey(s))
			lim := op.Limits
			if lim.HasMaxAge || (lim.DropOldest && lim.HasMaxSize) {
				l.wantWindow(keyspace.StreamShardAgeSpan(s), streamWindow)
			}
			if lim.DropOldest && lim.HasMaxSizePerTenant && tenant.HasTenant() {
				if span, err := keyspace.StreamByVisibleAtSpan(s, tenant); err == nil {
					l.wantWindow(span, streamWindow)
				}
			}
			if op.Event.HasName {
				if key, err := keyspace.StreamSchedByNameKey(s, tenant, op.Event.Name); err == nil {
					l.wantPoint(key)
				}
			}
		case commitrequest.StreamTruncate:
			wantTenant(uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant))
		case commitrequest.StreamPurgeTenant:
			wantTenant(uint64(op.Stream), keyspace.ForTenant(op.TenantTypeID, op.Tenant))
		case commitrequest.StreamExpire:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
			l.wantWindow(keyspace.StreamShardAgeSpan(uint64(op.Stream)), streamWindow)
		case commitrequest.StreamPromote:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
		case commitrequest.StreamCancel:
			s, tenant := uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(s, tenant)
			if key, err := keyspace.StreamSchedByIDKey(s, tenant, op.EventID); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.StreamExtend:
			s, tenant := uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(s, tenant)
			if key, err := keyspace.StreamSchedByIDKey(s, tenant, op.EventID); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.ConsumerSettle:
			tenant := tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			l.wantPoint(keyspace.ConsumerShardMetaKey(op.Consumer))
			if key, err := keyspace.ConsumerTenantStatsKey(op.Consumer, tenant); err == nil {
				l.wantPoint(key)
			}
			for _, b := range bands {
				if key, err := keyspace.ConsumerActiveKey(op.Consumer, tenant, b, op.EventID); err == nil {
					l.wantPoint(key)
				}
			}
		case commitrequest.ConsumerDeliver, commitrequest.ConsumerExpire, commitrequest.ConsumerBackfill:
			if id, ok := consumerOp(op); ok {
				l.wantPoint(keyspace.ConsumerShardMetaKey(id))
			}
		case commitrequest.ConsumerInsertDLQ:
			s, tenant := uint64(op.Stream), tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			l.wantPoint(keyspace.StreamShardStatsKey(s))
			l.wantPoint(keyspace.StreamEndKey(s))
			wantDLQ(l, op.Consumer, tenant, nil)
		case commitrequest.ConsumerRedrive:
			wantDLQ(l, op.Consumer, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant), op.Items)
		case commitrequest.ConsumerDeleteDLQ:
			wantDLQ(l, op.Consumer, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant), op.Items)
		case commitrequest.ConsumerSeek:
			tenant := tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(uint64(op.Stream), tenant)
			wantDLQ(l, op.Consumer, tenant, nil)
		case commitrequest.ScheduleFire:
			l.wantPoint(keyspace.ScheduleStateKey(op.Schedule))
			l.wantPoint(keyspace.StreamShardStatsKey(op.Schedule))
		case commitrequest.ScheduleLiquidate:
			l.wantPoint(keyspace.ScheduleStateKey(op.Schedule))
		default:
			wantOutbox(l, op)
		}
	}
	return l
}

// wantDLQ adds to l what an operation on the events items of the DLQ of the
// Consumer c for the tenant reads first: the state of the Consumer on the
// shard, the counts of the tenant, and the key of each event.
func wantDLQ(l *streamLoads, c uint64, tenant keyspace.Tenant, items []commitrequest.DeadLetter) {
	l.wantPoint(keyspace.ConsumerShardMetaKey(c))
	if key, err := keyspace.ConsumerTenantStatsKey(c, tenant); err == nil {
		l.wantPoint(key)
	}
	for _, it := range items {
		if key, err := keyspace.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID); err == nil {
			l.wantPoint(key)
		}
	}
}

// droppedConsumers returns the Consumers whose state on the shard the
// mutations delete with one range each, as the sync of the catalog writes the
// drop of a Consumer, and the Streams whose events they delete with one range
// each, as it writes the drop of a Stream.
func droppedConsumers(mutations []logentry.Mutation) (out, streams []uint64) {
	for _, m := range mutations {
		r, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		kind, id, ok := keyspace.GroupID(r.Lower)
		if !ok {
			continue
		}
		switch kind {
		case keys.ConsumerState:
			span := keyspace.ConsumerStateGroupSpan(id)
			if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
				out = append(out, id)
			}
		case keys.StreamEvent:
			span := keyspace.StreamEventGroupSpan(id)
			if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
				streams = append(streams, id)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), streams
}

type runStream struct {
	id          logentry.StreamID
	shard       keyspace.StreamShardStats
	shardLoaded bool
	shardDirty  bool
	end         uint64
	endLoaded   bool
	firstPos    uint64
	events      [][]byte
	// emitted counts the events of events that an emit added.
	emitted    uint64
	deleted    []uint64
	expiryDone bool
	// ages are the oldest visible events of the tenants, and scheds their
	// next scheduled events.
	ages    *kvcache.Window
	scheds  *kvcache.Window
	tenants []*runTenant
	byPart  map[string]*runTenant
}

type runTenant struct {
	tenant     keyspace.Tenant
	part       []byte
	eventKeys  keyspace.StreamTenantKeys
	statsKey   []byte
	stats      keyspace.StreamTenantStats
	has        bool
	loaded     bool
	statsDirty bool
	// minPosDirty is true when the run deleted the event at the lowest
	// position of the tenant, and finish moves the key of that position.
	minPosDirty bool
	// windows are the ranges of the events of the tenant, by
	// streamWindowKind. A decision reads few of them for most tenants that
	// it touches, so each is made when the run first uses it (window), and
	// nil before.
	windows [numStreamWindowKinds]*kvcache.Window
	// keys are the keys of the range of the tenant that diff holds.
	keys []string
}

// live reports whether t has events, visible or scheduled.
func (t *runTenant) live() bool { return t.stats.VisibleCount+t.stats.ScheduledCount > 0 }

// stream returns the state of the stream id in the run.
func (r *streamRun) stream(id logentry.StreamID) *runStream {
	if s, ok := r.str.byID[id]; ok {
		return s
	}
	s := &runStream{
		id:     id,
		ages:   kvcache.NewWindow(keyspace.StreamShardAgeSpan(uint64(id))),
		scheds: kvcache.NewWindow(keyspace.StreamShardSchedSpan(uint64(id))),
		byPart: map[string]*runTenant{},
	}
	r.str.byID[id] = s
	r.str.streams = append(r.str.streams, s)
	return s
}

// shardStats gives s the counts of the stream on the shard, and streamEnd
// its end. Each returns false when the run does not have it.
func (r *streamRun) shardStats(s *runStream) bool {
	if s.shardLoaded {
		return true
	}
	v, ok := r.kv.point(keyspace.StreamShardStatsKey(uint64(s.id)))
	if !ok {
		return false
	}
	s.shard = keyspace.StreamShardStats{NextSeq: 1}
	if v != nil {
		st, err := keyspace.DecodeStreamShardStats(v)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return false
		}
		s.shard = st
	}
	s.shardLoaded = true
	return true
}

func (r *streamRun) streamEnd(s *runStream) bool {
	if s.endLoaded {
		return true
	}
	v, ok := r.kv.point(keyspace.StreamEndKey(uint64(s.id)))
	if !ok {
		return false
	}
	end, err := decodeStreamEnd(v)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return false
	}
	s.end, s.firstPos, s.endLoaded = end, end, true
	return true
}

// tenant returns the state of the tenant of s in the run, with its counts.
// ok is false when the run does not have them.
func (r *streamRun) tenant(s *runStream, tenant keyspace.Tenant) (*runTenant, bool) {
	part, err := keyspace.EncodeStreamTenantPart(tenant)
	if err != nil {
		r.err = err
		return nil, false
	}
	t, found := s.byPart[string(part)]
	if !found {
		if t, err = newRunTenant(uint64(s.id), tenant, part); err != nil {
			r.err = err
			return nil, false
		}
		s.byPart[string(part)] = t
		s.tenants = append(s.tenants, t)
	}
	if t.loaded {
		return t, true
	}
	v, ok := r.kv.point(t.statsKey)
	if !ok {
		return nil, false
	}
	if v != nil {
		st, err := keyspace.DecodeStreamTenantStats(v)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return nil, false
		}
		t.stats, t.has = st, true
	}
	t.loaded = true
	return t, true
}

func newRunTenant(stream uint64, tenant keyspace.Tenant, part []byte) (*runTenant, error) {
	keys, err := keyspace.NewStreamTenantKeys(stream, tenant)
	if err != nil {
		return nil, err
	}
	return &runTenant{tenant: tenant, part: part, eventKeys: keys, statsKey: keys.StatsKey()}, nil
}

// streamWindowKind names a range of the events of a tenant.
type streamWindowKind uint8

const (
	// byVisibleWindow and bySeqWindow are the visible events by visible_at
	// and by sequence number, and schedByTimeWindow and schedBySeqWindow the
	// scheduled events by visible_at and by sequence number.
	byVisibleWindow streamWindowKind = iota
	bySeqWindow
	schedByTimeWindow
	schedBySeqWindow
)

// numStreamWindowKinds is the number of the kinds of streamWindowKind.
const numStreamWindowKinds = int(schedBySeqWindow) + 1

// window returns the range k of t, and makes it when the run did not use
// it before.
func (t *runTenant) window(k streamWindowKind) *kvcache.Window {
	if w := t.windows[k]; w != nil {
		return w
	}
	var span keyspace.Span
	switch k {
	case byVisibleWindow:
		span = t.eventKeys.ByVisibleAtSpan()
	case bySeqWindow:
		span = t.eventKeys.BySeqSpan()
	case schedByTimeWindow:
		span = t.eventKeys.SchedByTimeSpan()
	case schedBySeqWindow:
		span = t.eventKeys.SchedBySeqSpan()
	}
	w := kvcache.NewWindow(span)
	t.windows[k] = w
	return w
}

func (t *runTenant) byVisible() *kvcache.Window   { return t.window(byVisibleWindow) }
func (t *runTenant) bySeq() *kvcache.Window       { return t.window(bySeqWindow) }
func (t *runTenant) schedByTime() *kvcache.Window { return t.window(schedByTimeWindow) }
func (t *runTenant) schedBySeq() *kvcache.Window  { return t.window(schedBySeqWindow) }

// The keys of t, a tenant of s, among the oldest visible events, the next
// scheduled events, and the lowest positions of the tenants of s.
func ageKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardAgeKey(uint64(s.id), t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq)
}

func schedKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardSchedKey(uint64(s.id), t.stats.NextScheduledAt, t.stats.NextScheduledSeq)
}

func minPosKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardMinPosKey(uint64(s.id), t.stats.MinLivePos, keyspace.StreamOwnerTenant)
}

// stage notes key among the keys of the range of t that the entry writes.
func (t *runTenant) stage(key []byte) { t.keys = append(t.keys, string(key)) }

// putEvent and delEvent write and delete a key of an event of t: a key of an
// index of the events, or of a scheduled event by event ID or by name.
func (r *streamRun) putEvent(t *runTenant, key, value []byte) {
	t.stage(key)
	r.kv.putConflict(key, value, true)
}

func (r *streamRun) delEvent(t *runTenant, key []byte) {
	if r.kv.delConflict(key) {
		t.stage(key)
	}
}

// putStats writes the counts of t.
func (r *streamRun) putStats(t *runTenant) {
	t.statsDirty = true
	t.stage(t.statsKey)
	r.kv.put(t.statsKey, keyspace.EncodeStreamTenantStats(t.stats), false)
}

// putAge writes the key of t among the oldest visible events of s, and
// dropAge deletes it.
func (r *streamRun) putAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.Insert(key, t.part)
	r.kv.put(key, t.part, false)
}

func (r *streamRun) dropAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.Remove(key)
	r.kv.del(key)
}

// putSched writes the key of t among the next scheduled events of s, and
// dropSched deletes it.
func (r *streamRun) putSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.Insert(key, t.part)
	r.kv.put(key, t.part, false)
}

func (r *streamRun) dropSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.Remove(key)
	r.kv.del(key)
}

// emptied deletes the counts of t, and its key among the lowest positions
// of s, after the run deleted the last event of t.
func (r *streamRun) emptied(s *runStream, t *runTenant) {
	r.kv.del(minPosKey(s, t))
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, keyspace.StreamTenantStats{}, true
	if r.kv.del(t.statsKey) {
		t.stage(t.statsKey)
	}
}

// gone records that the event at the position pos of t, a tenant of s,
// is no longer live.
func (r *streamRun) gone(s *runStream, t *runTenant, pos uint64) {
	if !t.live() {
		r.emptied(s, t)
		return
	}
	if pos == t.stats.MinLivePos {
		t.minPosDirty = true
	}
	r.putStats(t)
}

// removeVisible deletes the visible event ev of t, a tenant of s, and its
// position in the Stream layer when deletePos is true. It moves the key of t
// among the oldest visible events of s when ev was the oldest. It returns
// false when the run does not have what it needs.
func (r *streamRun) removeVisible(s *runStream, t *runTenant, ev keyspace.ConsumerEvent, deletePos bool) bool {
	if !r.shardStats(s) {
		return false
	}
	size := uint64(ev.Size)
	if t.stats.VisibleCount == 0 || t.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		r.err = fmt.Errorf("stream %d deletes a visible event of %d bytes, and its counts do not hold it", s.id, size)
		return false
	}
	byVisible, err := keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamBySeqKey(uint64(s.id), t.tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamByEmittedAtKey(uint64(s.id), t.tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	t.byVisible().Remove(byVisible)
	t.bySeq().Remove(bySeq)
	r.delEvent(t, byVisible)
	r.delEvent(t, bySeq)
	r.delEvent(t, byEmitted)
	if deletePos {
		s.deleted = append(s.deleted, ev.Pos)
	}
	s.shard.VisibleCount--
	s.shard.VisibleBytes -= size
	s.shardDirty = true

	oldest := ev.VisibleAt == t.stats.OldestVisibleAt && ev.Seq == t.stats.OldestVisibleSeq
	if oldest {
		r.dropAge(s, t)
	}
	t.stats.VisibleCount--
	t.stats.VisibleBytes -= size
	if oldest {
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = 0, 0
		if t.stats.VisibleCount > 0 {
			next, found, ok := r.kv.first(t.byVisible())
			if !ok {
				return false
			}
			if !found {
				r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount)
				return false
			}
			_, _, at, nextSeq, err := keyspace.DecodeStreamByVisibleAtKey(next.Key)
			if err != nil {
				r.err = err
				return false
			}
			t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = at, nextSeq
			r.putAge(s, t)
		}
	}
	r.gone(s, t, ev.Pos)
	return true
}

// scheduledEvent returns the scheduled event of t, a tenant of s, with the
// event ID id, after the changes of the run. found is false when t has no
// such event, and ok is false when the run does not have it.
func (r *streamRun) scheduledEvent(s *runStream, t *runTenant, id [16]byte) (ev keyspace.StreamScheduled, found, ok bool) {
	key, err := keyspace.StreamSchedByIDKey(uint64(s.id), t.tenant, id)
	if err != nil {
		r.err = err
		return ev, false, false
	}
	v, found, ok := r.kv.lookup(key)
	if !ok || !found {
		return ev, false, ok
	}
	if ev, err = keyspace.DecodeStreamScheduled(v); err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return ev, false, false
	}
	return ev, true, true
}

// unschedule deletes the keys of the scheduled event ev of t, a tenant of s,
// with the event ID id, and moves the key of t among the next scheduled
// events of s when ev was the next one. It returns false when the run does
// not have what it needs.
func (r *streamRun) unschedule(s *runStream, t *runTenant, id [16]byte, ev keyspace.StreamScheduled) bool {
	size := uint64(ev.Size)
	if t.stats.ScheduledCount == 0 || t.stats.ScheduledBytes < size || s.shard.ScheduledCount == 0 || s.shard.ScheduledBytes < size {
		r.err = fmt.Errorf("stream %d deletes a scheduled event of %d bytes, and its counts do not hold it", s.id, size)
		return false
	}
	st, tenant := uint64(s.id), t.tenant
	byID, err := keyspace.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	byTime, err := keyspace.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	if ev.HasName {
		byName, err := keyspace.StreamSchedByNameKey(st, tenant, ev.Name)
		if err != nil {
			r.err = err
			return false
		}
		r.delEvent(t, byName)
	}
	r.delEvent(t, byID)
	r.delEvent(t, byTime)
	r.delEvent(t, bySeq)
	r.delEvent(t, byEmitted)
	t.schedByTime().Remove(byTime)
	t.schedBySeq().Remove(bySeq)
	s.shard.ScheduledCount--
	s.shard.ScheduledBytes -= size
	s.shardDirty = true

	next := t.stats.NextScheduledAt == ev.VisibleAt && t.stats.NextScheduledSeq == ev.Seq
	if next {
		r.dropSched(s, t)
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = 0, 0
	}
	t.stats.ScheduledCount--
	t.stats.ScheduledBytes -= size
	if !next || t.stats.ScheduledCount == 0 {
		return true
	}
	kv, found, ok := r.kv.first(t.schedByTime())
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d scheduled events and no event in its index by visible_at", s.id, t.stats.ScheduledCount)
		return false
	}
	_, _, at, nextSeq, err := keyspace.DecodeStreamSchedByTimeKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	t.stats.NextScheduledAt, t.stats.NextScheduledSeq = at, nextSeq
	r.putSched(s, t)
	return true
}

// addVisible writes the keys of a visible event of t, a tenant of s, with
// the sequence number seq and the visible_at visibleAt, and counts it. It
// returns false when the run does not have what it needs.
func (r *streamRun) addVisible(s *runStream, t *runTenant, seq uint64, visibleAt int64, ev keyspace.StreamByVisibleAtValue) bool {
	st, tenant := uint64(s.id), t.tenant
	bySeq, err := keyspace.StreamBySeqKey(st, tenant, seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamByEmittedAtKey(st, tenant, ev.EmittedAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	byVisible, err := keyspace.StreamByVisibleAtKey(st, tenant, visibleAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	seqValue := keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt})
	visibleValue := keyspace.EncodeStreamByVisibleAtValue(ev)
	r.putEvent(t, bySeq, seqValue)
	r.putEvent(t, byEmitted, keyspace.EncodeStreamByEmittedAtValue(keyspace.StreamByEmittedAtValue{StreamEventRef: ev.StreamEventRef, VisibleAt: visibleAt}))
	r.putEvent(t, byVisible, visibleValue)
	t.bySeq().Insert(bySeq, seqValue)
	t.byVisible().Insert(byVisible, visibleValue)
	size := uint64(ev.Size)
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	older := t.stats.VisibleCount == 0 || visibleAt < t.stats.OldestVisibleAt || (visibleAt == t.stats.OldestVisibleAt && seq < t.stats.OldestVisibleSeq)
	if older {
		if t.stats.VisibleCount > 0 {
			r.dropAge(s, t)
		}
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = visibleAt, seq
		r.putAge(s, t)
	}
	t.stats.VisibleCount++
	t.stats.VisibleBytes += size
	return r.routeVisible(s, t, byVisible, ev)
}

// becomeVisible makes the event ev of t, a tenant of s, with the sequence
// number seq, visible at visibleAt: in the indexes of the visible events of
// a Stream, which give it to its Consumers, or straight in the events that
// wait for a delivery by a Queue.
func (r *streamRun) becomeVisible(s *runStream, t *runTenant, seq uint64, visibleAt int64, ev keyspace.StreamByVisibleAtValue) bool {
	if _, ok := queueOf(r.con.set, s.id); !ok {
		return r.addVisible(s, t, seq, visibleAt, ev)
	}
	return r.routeQueue(s, t, ev.EventID, keyspace.ConsumerEvent{
		StreamEventRef: ev.StreamEventRef, Seq: seq, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt,
		HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
	})
}

// addScheduled writes the keys of the scheduled event ev of t, a tenant of
// s, with the event ID id, and counts it.
func (r *streamRun) addScheduled(s *runStream, t *runTenant, id [16]byte, ev keyspace.StreamScheduled) bool {
	st, tenant := uint64(s.id), t.tenant
	byID, err := keyspace.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	byTime, err := keyspace.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	idValue := keyspace.EncodeStreamEventIDValue(id)
	if ev.HasName && !defectOn(defectNameNotHeld) {
		byName, err := keyspace.StreamSchedByNameKey(st, tenant, ev.Name)
		if err != nil {
			r.err = err
			return false
		}
		r.putEvent(t, byName, idValue)
	}
	r.putEvent(t, byID, keyspace.EncodeStreamScheduled(ev))
	r.putEvent(t, byTime, idValue)
	r.putEvent(t, bySeq, idValue)
	r.putEvent(t, byEmitted, idValue)
	t.schedByTime().Insert(byTime, idValue)
	t.schedBySeq().Insert(bySeq, idValue)
	size := uint64(ev.Size)
	s.shard.ScheduledCount++
	s.shard.ScheduledBytes += size
	s.shardDirty = true
	if t.stats.ScheduledCount == 0 || ev.VisibleAt < t.stats.NextScheduledAt || (ev.VisibleAt == t.stats.NextScheduledAt && ev.Seq < t.stats.NextScheduledSeq) {
		if t.stats.ScheduledCount > 0 {
			r.dropSched(s, t)
		}
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = ev.VisibleAt, ev.Seq
		r.putSched(s, t)
	}
	t.stats.ScheduledCount++
	t.stats.ScheduledBytes += size
	return true
}

// finish moves the key of each tenant whose event at its lowest position
// the run deleted to the lowest position of its events that remain: the
// lower of the first visible event and the first scheduled event by
// sequence number, because the positions of the events of a tenant grow
// with their sequence numbers. It returns false when the run does not have
// what it needs.
func (r *streamRun) finish() bool {
	for _, s := range r.str.streams {
		for _, t := range s.tenants {
			if !t.minPosDirty {
				continue
			}
			pos, ok := r.lowestPos(s, t)
			if !ok {
				return false
			}
			if pos != t.stats.MinLivePos {
				r.kv.del(minPosKey(s, t))
				t.stats.MinLivePos = pos
				r.kv.put(minPosKey(s, t), t.part, false)
				r.putStats(t)
			}
			t.minPosDirty = false
		}
	}
	return true
}

// lowestPos returns the lowest position of the events of t, a tenant of s
// with events.
func (r *streamRun) lowestPos(s *runStream, t *runTenant) (uint64, bool) {
	pos := uint64(math.MaxUint64)
	if _, queue := queueOf(r.con.set, s.id); queue && t.stats.VisibleCount > 0 {
		low, ok := r.lowestQueued(s, t)
		if !ok {
			return 0, false
		}
		pos = low
	} else if t.stats.VisibleCount > 0 {
		kv, found, ok := r.kv.first(t.bySeq())
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event by sequence number", s.id, t.stats.VisibleCount)
			return 0, false
		}
		v, err := keyspace.DecodeStreamBySeqValue(kv.Value)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return 0, false
		}
		pos = v.Pos
	}
	if t.stats.ScheduledCount > 0 {
		kv, found, ok := r.kv.first(t.schedBySeq())
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a tenant with %d scheduled events and no event by sequence number", s.id, t.stats.ScheduledCount)
			return 0, false
		}
		id, err := keyspace.DecodeStreamEventIDValue(kv.Value)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return 0, false
		}
		ev, found, ok := r.scheduledEvent(s, t, id)
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a scheduled event by sequence number with no key by event ID", s.id)
			return 0, false
		}
		pos = min(pos, ev.Pos)
	}
	return pos, true
}

// lowestQueued returns the lowest position of the events of t, a tenant of
// the Queue s, that the Queue holds: the first of its events that are not
// settled by sequence number.
func (r *streamRun) lowestQueued(s *runStream, t *runTenant) (uint64, bool) {
	c, ok := r.consumerOf(uint64(s.id), s.id)
	if !ok {
		return 0, false
	}
	if c == nil {
		r.err = fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", s.id)
		return 0, false
	}
	ct, ok := r.ctenant(c, t.tenant)
	if !ok {
		return 0, false
	}
	kv, found, ok := r.kv.first(ct.unsettled(keyspace.BandInStream))
	if !ok {
		return 0, false
	}
	if !found {
		r.err = fmt.Errorf("queue %d has a tenant with %d events and no event that is not settled", s.id, t.stats.VisibleCount)
		return 0, false
	}
	u, err := keyspace.DecodeConsumerUnsettled(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("queue %d: %w", s.id, err)
		return 0, false
	}
	return u.Pos, true
}
