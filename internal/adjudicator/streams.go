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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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

// optionalOf returns s when has is true, and no value otherwise: an
// optional field of an event of the log.
func optionalOf(has bool, s string) opt.Val[string] {
	if !has {
		return opt.None[string]()
	}
	return opt.Some(s)
}

// tenantOf returns the Tenant of the tenant type ID and the tenant ID of an
// event of the log, or NoTenant when has is false.
func tenantOf(has bool, typeID uint64, id string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(ids.TenantTypeID(typeID), id)
	}
	return keyspace.NoTenant()
}

// streamEndValue returns the value of the key of the end of a stream that
// the State Machine writes: the end as 8 bytes, big endian.
func streamEndValue(end uint64) []byte { return binary.BigEndian.AppendUint64(nil, end) }

// decodeStreamEnd returns the end of a stream from the value of its key,
// which holds no value when the key does not exist. The positions that the
// State Machine retired can follow the 8 bytes of the end. A stream with no
// key has the end 0.
func decodeStreamEnd(v opt.Val[[]byte]) (uint64, error) {
	value, found := v.Get()
	if !found {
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
	return len(writtenRanges([]logentry.Mutation{m})) > 0
}

// referencedStreams returns the Streams that req references, in increasing
// order: the Stream of each operation of its StreamOps, and the Stream of
// each of its reads that begins in the keys of the events of a Stream.
func referencedStreams(req commitrequest.Request) []logentry.StreamID {
	var out []logentry.StreamID
	for _, op := range req.StreamOps {
		if id, ok := op.StreamID(); ok && id != 0 {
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

// checkStreamOps returns the Streams that req references, as
// referencedStreams gives them. It fails when req has StreamOps that the
// Adjudicator cannot decide, or references Streams or the outbox while the
// Adjudicator has no reader of the state that it does not hold: an
// operation is nil or names no stream, an event is too large to count, an
// event or a tenant has a tenant ID that a key cannot hold, two events of
// one stream have different limits, a limit is not more than 0, an event has
// a name with no Schedule or an empty name, a Schedule has a kind with no
// meaning, or a mutation of the request also writes the state of the
// Streams.
func checkStreamOps(req commitrequest.Request, read commitrequest.ReadState) ([]logentry.StreamID, error) {
	if i := slices.Index(req.StreamOps, nil); i >= 0 {
		return nil, fmt.Errorf("stream operation %d of %d is nil, and the operations are the types of commitrequest.StreamOp", i, len(req.StreamOps))
	}
	streams := referencedStreams(req)
	if (len(streams) > 0 || slices.ContainsFunc(req.StreamOps, usesOutbox)) && read == nil {
		return nil, fmt.Errorf("commit request references %d streams or the outbox, but the Adjudicator has no ReadState reader", len(streams))
	}
	if len(req.StreamOps) == 0 {
		return streams, nil
	}
	liquidations := !slices.ContainsFunc(req.StreamOps, func(op commitrequest.StreamOp) bool {
		_, ok := op.(commitrequest.ScheduleLiquidate)
		return !ok
	})
	for i, m := range req.Mutations {
		if touchesStreams(m) && (!liquidations || !req.ChangesCatalog) {
			return nil, fmt.Errorf("commit request has %d stream operations, and its mutation %d writes the state of the streams too", len(req.StreamOps), i)
		}
	}
	c := &opCheck{req: req, n: len(req.StreamOps)}
	for i, op := range req.StreamOps {
		c.i = i
		if err := op.AcceptStreamOp(c); err != nil {
			return nil, err
		}
	}
	return streams, nil
}

// opCheck checks the operation i of the n StreamOps of req, as
// checkStreamOps says. seen holds the limits of each stream of an emit
// before it.
type opCheck struct {
	req  commitrequest.Request
	i, n int
	seen []streamLimitsOf
}

// streamLimitsOf is the limits of the emits to one stream.
type streamLimitsOf struct {
	stream logentry.StreamID
	limits commitrequest.StreamLimits
}

// onStream fails when op, which names a stream and the tenant tenant, runs
// alone in a request with more, names the stream 0, or has a tenant that a
// key of the stream cannot hold.
func (c *opCheck) onStream(op commitrequest.StreamOp, tenant keyspace.Tenant) error {
	if err := c.alone(op); err != nil {
		return err
	}
	stream, _ := op.StreamID()
	if stream == 0 {
		return fmt.Errorf("stream operation %d of %d names the stream 0, which is no stream", c.i, c.n)
	}
	if id, ok := tenant.ID(); ok && id == "" {
		return fmt.Errorf("stream operation %d of %d has an empty tenant ID", c.i, c.n)
	}
	if _, err := streamkey.StreamTenantStatsKey(stream, tenant); err != nil {
		return fmt.Errorf("stream operation %d of %d: %w", c.i, c.n, err)
	}
	return nil
}

// alone fails when op runs alone and its request has more.
func (c *opCheck) alone(op commitrequest.StreamOp) error {
	if op.RunsAlone() && (c.n > 1 || len(c.req.Mutations) > 0 || len(c.req.Marks) > 0) {
		return fmt.Errorf("stream operation %d of %d is a %T, which runs alone in its request", c.i, c.n, op)
	}
	return nil
}

// outbox fails when op, an operation of EMIT ASYNC INTO, runs alone in a
// request with more, or with err, the error of its own check.
func (c *opCheck) outbox(op commitrequest.StreamOp, err error) error {
	if aerr := c.alone(op); aerr != nil {
		return aerr
	}
	if err != nil {
		return fmt.Errorf("stream operation %d of %d %w", c.i, c.n, err)
	}
	return nil
}

func (c *opCheck) VisitStreamEmit(op commitrequest.StreamEmit) error {
	stream := op.Stream
	if err := checkEmit(op); err != nil {
		return fmt.Errorf("stream operation %d of %d emits to stream %d, %w", c.i, c.n, stream, err)
	}
	j := slices.IndexFunc(c.seen, func(s streamLimitsOf) bool { return s.stream == stream })
	switch {
	case j < 0:
		c.seen = append(c.seen, streamLimitsOf{stream, op.Limits})
	case c.seen[j].limits != op.Limits:
		return fmt.Errorf("stream operation %d of %d emits to stream %d with limits that differ from those of an earlier emit to it", c.i, c.n, stream)
	}
	return c.onStream(op, tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant))
}

func (c *opCheck) VisitStreamTruncate(op commitrequest.StreamTruncate) error {
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitStreamPurgeTenant(op commitrequest.StreamPurgeTenant) error {
	return c.onStream(op, keyspace.ForTenant(op.TenantTypeID, op.Tenant))
}

func (c *opCheck) VisitStreamExpire(op commitrequest.StreamExpire) error {
	if op.MaxAgeMicros <= 0 {
		return fmt.Errorf("stream operation %d of %d expires the events of stream %d with a max_age that is not more than 0", c.i, c.n, op.Stream)
	}
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitStreamPromote(op commitrequest.StreamPromote) error {
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitStreamCancel(op commitrequest.StreamCancel) error {
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitStreamExtend(op commitrequest.StreamExtend) error {
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerDeliver(op commitrequest.ConsumerDeliver) error {
	if op.Max <= 0 || op.Max > commitrequest.MaxDeliveredEvents {
		return fmt.Errorf("stream operation %d of %d delivers %d events, and a delivery takes 1 to %d", c.i, c.n, op.Max, commitrequest.MaxDeliveredEvents)
	}
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	if op.Action < commitrequest.SettleAck || op.Action > commitrequest.SettleDefer {
		return fmt.Errorf("stream operation %d of %d settles with the action %d, which has no meaning", c.i, c.n, op.Action)
	}
	delayed := op.Action == commitrequest.SettleNak || op.Action == commitrequest.SettleDefer
	if delay, ok := op.Delay.Get(); ok && (!delayed || delay < 0 || delay > commitrequest.MaxNakDelayMicros) {
		return fmt.Errorf("stream operation %d of %d settles with a delay that a NAK or a DEFER cannot have", c.i, c.n)
	}
	if op.Action == commitrequest.SettleDefer && !op.Delay.IsSome() {
		return fmt.Errorf("stream operation %d of %d defers with no delay", c.i, c.n)
	}
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerExpire(op commitrequest.ConsumerExpire) error {
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitConsumerBackfill(op commitrequest.ConsumerBackfill) error {
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitConsumerRedrive(op commitrequest.ConsumerRedrive) error {
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerDeleteDLQ(op commitrequest.ConsumerDeleteDLQ) error {
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerSeek(op commitrequest.ConsumerSeek) error {
	if op.To < commitrequest.SeekEarliest || op.To > commitrequest.SeekSeq {
		return fmt.Errorf("stream operation %d of %d seeks to the place %d, which has no meaning", c.i, c.n, op.To)
	}
	return c.onStream(op, op.Tenant)
}

func (c *opCheck) VisitConsumerInsertDLQ(op commitrequest.ConsumerInsertDLQ) error {
	switch {
	case op.Reason < consumerkey.DeadLetterMaxDeliver || op.Reason > consumerkey.DeadLetterMaxDefer:
		return fmt.Errorf("stream operation %d of %d puts an event in a DLQ with the reason %d, which has no meaning", c.i, c.n, op.Reason)
	case op.Event.Size() > math.MaxUint32:
		return fmt.Errorf("stream operation %d of %d puts an event of %d bytes in a DLQ, more than %d", c.i, c.n, op.Event.Size(), uint64(math.MaxUint32))
	}
	return c.onStream(op, tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant))
}

func (c *opCheck) VisitScheduleFire(op commitrequest.ScheduleFire) error {
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitScheduleLiquidate(op commitrequest.ScheduleLiquidate) error {
	if !c.req.ChangesCatalog {
		return fmt.Errorf("stream operation %d of %d counts the skipped times of a schedule in a request that does not change the catalog", c.i, c.n)
	}
	return c.onStream(op, keyspace.NoTenant())
}

func (c *opCheck) VisitOutboxEmit(op commitrequest.OutboxEmit) error {
	return c.outbox(op, checkOutboxEmit(op))
}

func (c *opCheck) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	return c.outbox(op, checkOutboxDeliver(op))
}

func (c *opCheck) VisitOutboxAck(op commitrequest.OutboxAck) error {
	return c.outbox(op, checkOutboxAck(op))
}

func (c *opCheck) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	err := checkOutboxTenant(op.Dst)
	if err == nil {
		err = checkOutboxCount(len(op.EventIDs), commitrequest.MaxOutboxEvents)
	}
	return c.outbox(op, err)
}

func (c *opCheck) VisitOutboxClearPendingRetire(op commitrequest.OutboxClearPendingRetire) error {
	return c.outbox(op, checkOutboxTenant(op.Dst))
}

func (c *opCheck) VisitOutboxDiscard(op commitrequest.OutboxDiscard) error {
	return c.outbox(op, checkOutboxDiscard(op))
}

func (c *opCheck) VisitOutboxDrop(op commitrequest.OutboxDrop) error {
	return c.outbox(op, checkOutboxDrop(op))
}

func (c *opCheck) VisitOutboxRecordCutoff(op commitrequest.OutboxRecordCutoff) error {
	if op.OriginShardID == "" {
		return c.outbox(op, errors.New("names no sender shard"))
	}
	return c.outbox(op, checkOutboxTenant(op.Dst))
}

func (c *opCheck) VisitOutboxSweep(op commitrequest.OutboxSweep) error { return c.outbox(op, nil) }

func (c *opCheck) VisitTenantPurge(op commitrequest.TenantPurge) error {
	if err := checkTenantPurge(op); err != nil {
		return fmt.Errorf("stream operation %d of %d %w", c.i, c.n, err)
	}
	return nil
}

// checkEmit fails when the StreamEmit e cannot be decided.
func checkEmit(e commitrequest.StreamEmit) error {
	l, s := e.Limits, e.Schedule
	maxAge, hasMaxAge := l.MaxAge.Get()
	switch {
	case (hasMaxAge && maxAge <= 0) || l.MaxSize == opt.Some[uint64](0) || l.MaxSizePerTenant == opt.Some[uint64](0):
		return errors.New("which has a limit that is not more than 0")
	case l.IsQueue && (l.MaxAge.IsSome() || l.DropOldest):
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
		l.wantWindow(streamkey.StreamShardSchedSpan(id), streamWindow)
	}
	w := opWants{l: l}
	for _, op := range req.StreamOps {
		// No method of opWants fails.
		_ = op.AcceptStreamOp(w)
	}
	return l
}

// opWants adds to l what each operation that it visits reads first. Its
// methods return no error.
type opWants struct{ l *streamLoads }

// tenant adds the counts of the stream s and of its tenant.
func (w opWants) tenant(s ids.ObjectID, tenant keyspace.Tenant) {
	w.l.wantPoint(streamkey.StreamShardStatsKey(s))
	if key, err := streamkey.StreamTenantStatsKey(s, tenant); err == nil {
		w.l.wantPoint(key)
	}
}

// scheduled adds the counts of the stream s and of the tenant, and the
// scheduled event of the tenant with the event ID id.
func (w opWants) scheduled(s ids.ObjectID, tenant keyspace.Tenant, id [16]byte) {
	w.tenant(s, tenant)
	if key, err := streamkey.StreamSchedByIDKey(s, tenant, id); err == nil {
		w.l.wantPoint(key)
	}
}

func (w opWants) VisitStreamEmit(op commitrequest.StreamEmit) error {
	l := w.l
	s, tenant := op.Stream, tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
	w.tenant(s, tenant)
	l.wantPoint(streamkey.StreamEndKey(s))
	lim := op.Limits
	if lim.MaxAge.IsSome() || (lim.DropOldest && lim.MaxSize.IsSome()) {
		l.wantWindow(streamkey.StreamShardAgeSpan(s), streamWindow)
	}
	if lim.DropOldest && lim.MaxSizePerTenant.IsSome() && tenant.HasTenant() {
		if span, err := streamkey.StreamByVisibleAtSpan(s, tenant); err == nil {
			l.wantWindow(span, streamWindow)
		}
	}
	if op.Event.HasName {
		if key, err := streamkey.StreamSchedByNameKey(s, tenant, op.Event.Name); err == nil {
			l.wantPoint(key)
		}
	}
	return nil
}

func (w opWants) VisitStreamTruncate(op commitrequest.StreamTruncate) error {
	w.tenant(op.Stream, op.Tenant)
	return nil
}

func (w opWants) VisitStreamPurgeTenant(op commitrequest.StreamPurgeTenant) error {
	w.tenant(op.Stream, keyspace.ForTenant(op.TenantTypeID, op.Tenant))
	return nil
}

func (w opWants) VisitStreamExpire(op commitrequest.StreamExpire) error {
	w.l.wantPoint(streamkey.StreamShardStatsKey(op.Stream))
	w.l.wantWindow(streamkey.StreamShardAgeSpan(op.Stream), streamWindow)
	return nil
}

func (w opWants) VisitStreamPromote(op commitrequest.StreamPromote) error {
	w.l.wantPoint(streamkey.StreamShardStatsKey(op.Stream))
	return nil
}

func (w opWants) VisitStreamCancel(op commitrequest.StreamCancel) error {
	w.scheduled(op.Stream, op.Tenant, op.EventID)
	return nil
}

func (w opWants) VisitStreamExtend(op commitrequest.StreamExtend) error {
	w.scheduled(op.Stream, op.Tenant, op.EventID)
	return nil
}

func (w opWants) VisitConsumerDeliver(op commitrequest.ConsumerDeliver) error {
	w.l.wantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	return nil
}

func (w opWants) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	l, tenant := w.l, op.Tenant
	l.wantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	if key, err := consumerkey.ConsumerTenantStatsKey(op.Consumer, tenant); err == nil {
		l.wantPoint(key)
	}
	for _, b := range bands {
		if key, err := consumerkey.ConsumerActiveKey(op.Consumer, tenant, b, op.EventID); err == nil {
			l.wantPoint(key)
		}
	}
	return nil
}

func (w opWants) VisitConsumerExpire(op commitrequest.ConsumerExpire) error {
	w.l.wantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	return nil
}

func (w opWants) VisitConsumerBackfill(op commitrequest.ConsumerBackfill) error {
	w.l.wantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	return nil
}

func (w opWants) VisitConsumerRedrive(op commitrequest.ConsumerRedrive) error {
	wantDLQ(w.l, op.Consumer, op.Tenant, op.Items)
	return nil
}

func (w opWants) VisitConsumerDeleteDLQ(op commitrequest.ConsumerDeleteDLQ) error {
	wantDLQ(w.l, op.Consumer, op.Tenant, op.Items)
	return nil
}

func (w opWants) VisitConsumerSeek(op commitrequest.ConsumerSeek) error {
	w.tenant(op.Stream, op.Tenant)
	wantDLQ(w.l, op.Consumer, op.Tenant, nil)
	return nil
}

func (w opWants) VisitConsumerInsertDLQ(op commitrequest.ConsumerInsertDLQ) error {
	s, tenant := op.Stream, tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
	w.l.wantPoint(streamkey.StreamShardStatsKey(s))
	w.l.wantPoint(streamkey.StreamEndKey(s))
	wantDLQ(w.l, op.Consumer, tenant, nil)
	return nil
}

func (w opWants) VisitScheduleFire(op commitrequest.ScheduleFire) error {
	w.l.wantPoint(streamkey.ScheduleStateKey(op.Schedule))
	w.l.wantPoint(streamkey.StreamShardStatsKey(op.Schedule))
	return nil
}

func (w opWants) VisitScheduleLiquidate(op commitrequest.ScheduleLiquidate) error {
	w.l.wantPoint(streamkey.ScheduleStateKey(op.Schedule))
	return nil
}

func (w opWants) VisitOutboxEmit(commitrequest.OutboxEmit) error { return nil }

func (w opWants) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	wantOutboxDeliver(w.l, op)
	return nil
}

func (w opWants) VisitOutboxAck(op commitrequest.OutboxAck) error {
	wantOutboxAck(w.l, op)
	return nil
}

func (w opWants) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	wantOutboxRetireDedup(w.l, op)
	return nil
}

func (w opWants) VisitOutboxClearPendingRetire(commitrequest.OutboxClearPendingRetire) error {
	return nil
}

func (w opWants) VisitOutboxDiscard(commitrequest.OutboxDiscard) error { return nil }
func (w opWants) VisitOutboxDrop(commitrequest.OutboxDrop) error       { return nil }

func (w opWants) VisitOutboxRecordCutoff(commitrequest.OutboxRecordCutoff) error { return nil }
func (w opWants) VisitOutboxSweep(commitrequest.OutboxSweep) error               { return nil }

func (w opWants) VisitTenantPurge(op commitrequest.TenantPurge) error {
	wantTenantPurge(w.l, op)
	return nil
}

// wantDLQ adds to l what an operation on the events items of the DLQ of the
// Consumer c for the tenant reads first: the state of the Consumer on the
// shard, the counts of the tenant, and the key of each event.
func wantDLQ(l *streamLoads, c ids.ObjectID, tenant keyspace.Tenant, items []commitrequest.DeadLetter) {
	l.wantPoint(consumerkey.ConsumerShardMetaKey(c))
	if key, err := consumerkey.ConsumerTenantStatsKey(c, tenant); err == nil {
		l.wantPoint(key)
	}
	for _, it := range items {
		if key, err := consumerkey.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID); err == nil {
			l.wantPoint(key)
		}
	}
}

// droppedConsumers returns the Consumers whose state on the shard the
// mutations delete with one range each, as the sync of the catalog writes the
// drop of a Consumer, and the Streams whose events they delete with one range
// each, as it writes the drop of a Stream.
func droppedConsumers(mutations []logentry.Mutation) (out, streams []ids.ObjectID) {
	for _, m := range mutations {
		r, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		kind, group, ok := keyspace.GroupID(r.Lower)
		if !ok {
			continue
		}
		id := ids.ObjectID(group)
		switch kind {
		case keys.ConsumerState:
			span := consumerkey.ConsumerStateGroupSpan(id)
			if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
				out = append(out, id)
			}
		case keys.StreamEvent:
			span := streamkey.StreamEventGroupSpan(id)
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
	shard       streamkey.StreamShardStats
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
	eventKeys  streamkey.StreamTenantKeys
	statsKey   []byte
	stats      streamkey.StreamTenantStats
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
		ages:   kvcache.NewWindow(streamkey.StreamShardAgeSpan(id)),
		scheds: kvcache.NewWindow(streamkey.StreamShardSchedSpan(id)),
		byPart: map[string]*runTenant{},
	}
	r.str.byID[id] = s
	r.str.streams = append(r.str.streams, s)
	return s
}

// shardStats gives s the counts of the stream on the shard, and streamEnd
// its end.
func (r *streamRun) shardStats(s *runStream) Step[struct{}] {
	if s.shardLoaded {
		return Ready(struct{}{})
	}
	val, ab, ok := r.kv.point(streamkey.StreamShardStatsKey(s.id)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	s.shard = streamkey.StreamShardStats{NextSeq: 1}
	if value, found := val.Get(); found {
		st, err := streamkey.DecodeStreamShardStats(value)
		if err != nil {
			return Fault[struct{}](fmt.Errorf("stream %d: %w", s.id, err))
		}
		s.shard = st
	}
	s.shardLoaded = true
	return Ready(struct{}{})
}

func (r *streamRun) streamEnd(s *runStream) Step[struct{}] {
	if s.endLoaded {
		return Ready(struct{}{})
	}
	val, ab, ok := r.kv.point(streamkey.StreamEndKey(s.id)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	end, err := decodeStreamEnd(val)
	if err != nil {
		return Fault[struct{}](fmt.Errorf("stream %d: %w", s.id, err))
	}
	s.end, s.firstPos, s.endLoaded = end, end, true
	return Ready(struct{}{})
}

// tenant returns the state of the tenant of s in the run, with its counts.
func (r *streamRun) tenant(s *runStream, tenant keyspace.Tenant) Step[*runTenant] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return Fault[*runTenant](err)
	}
	t, found := s.byPart[string(part)]
	if !found {
		if t, err = newRunTenant(s.id, tenant, part); err != nil {
			return Fault[*runTenant](err)
		}
		s.byPart[string(part)] = t
		s.tenants = append(s.tenants, t)
	}
	if t.loaded {
		return Ready(t)
	}
	val, ab, ok := r.kv.point(t.statsKey).Unwrap()
	if !ok {
		return ab.Into[*runTenant]()
	}
	if value, found := val.Get(); found {
		st, err := streamkey.DecodeStreamTenantStats(value)
		if err != nil {
			return Fault[*runTenant](fmt.Errorf("stream %d: %w", s.id, err))
		}
		t.stats, t.has = st, true
	}
	t.loaded = true
	return Ready(t)
}

func newRunTenant(stream ids.ObjectID, tenant keyspace.Tenant, part []byte) (*runTenant, error) {
	keys, err := streamkey.NewStreamTenantKeys(stream, tenant)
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
	return streamkey.StreamShardAgeKey(s.id, t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq)
}

func schedKey(s *runStream, t *runTenant) []byte {
	return streamkey.StreamShardSchedKey(s.id, t.stats.NextScheduledAt, t.stats.NextScheduledSeq)
}

func minPosKey(s *runStream, t *runTenant) []byte {
	return streamkey.StreamShardMinPosKey(s.id, t.stats.MinLivePos, streamkey.StreamOwnerTenant)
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
	r.kv.put(t.statsKey, streamkey.EncodeStreamTenantStats(t.stats), false)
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
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, streamkey.StreamTenantStats{}, true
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
// among the oldest visible events of s when ev was the oldest.
func (r *streamRun) removeVisible(s *runStream, t *runTenant, ev consumerkey.ConsumerEvent, deletePos bool) Step[struct{}] {
	if _, ab, ok := r.shardStats(s).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	if t.stats.VisibleCount == 0 || t.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		return Fault[struct{}](fmt.Errorf("stream %d deletes a visible event of %d bytes, and its counts do not hold it", s.id, size))
	}
	byVisible, err := streamkey.StreamByVisibleAtKey(s.id, t.tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	bySeq, err := streamkey.StreamBySeqKey(s.id, t.tenant, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamByEmittedAtKey(s.id, t.tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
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
			fnext, ab, ok := r.kv.first(t.byVisible()).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			next, found := fnext.Get()
			if !found {
				return Fault[struct{}](fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount))
			}
			_, _, at, nextSeq, err := streamkey.DecodeStreamByVisibleAtKey(next.Key)
			if err != nil {
				return Fault[struct{}](err)
			}
			t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = at, nextSeq
			r.putAge(s, t)
		}
	}
	r.gone(s, t, ev.Pos)
	return Ready(struct{}{})
}

// scheduledEvent returns the scheduled event of t, a tenant of s, with the
// event ID id, after the changes of the run.
func (r *streamRun) scheduledEvent(s *runStream, t *runTenant, id [16]byte) Step[opt.Val[streamkey.StreamScheduled]] {
	key, err := streamkey.StreamSchedByIDKey(s.id, t.tenant, id)
	if err != nil {
		return Fault[opt.Val[streamkey.StreamScheduled]](err)
	}
	val, ab, ok := r.kv.lookup(key).Unwrap()
	if !ok {
		return ab.Into[opt.Val[streamkey.StreamScheduled]]()
	}
	v, found := val.Get()
	if !found {
		return Ready(opt.None[streamkey.StreamScheduled]())
	}
	ev, err := streamkey.DecodeStreamScheduled(v)
	if err != nil {
		return Fault[opt.Val[streamkey.StreamScheduled]](fmt.Errorf("stream %d: %w", s.id, err))
	}
	return Ready(opt.Some(ev))
}

// unschedule deletes the keys of the scheduled event ev of t, a tenant of s,
// with the event ID id, and moves the key of t among the next scheduled
// events of s when ev was the next one.
func (r *streamRun) unschedule(s *runStream, t *runTenant, id [16]byte, ev streamkey.StreamScheduled) Step[struct{}] {
	size := uint64(ev.Size)
	if t.stats.ScheduledCount == 0 || t.stats.ScheduledBytes < size || s.shard.ScheduledCount == 0 || s.shard.ScheduledBytes < size {
		return Fault[struct{}](fmt.Errorf("stream %d deletes a scheduled event of %d bytes, and its counts do not hold it", s.id, size))
	}
	st, tenant := s.id, t.tenant
	byID, err := streamkey.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		return Fault[struct{}](err)
	}
	byTime, err := streamkey.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	bySeq, err := streamkey.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	if name, ok := ev.Name.Get(); ok {
		byName, err := streamkey.StreamSchedByNameKey(st, tenant, name)
		if err != nil {
			return Fault[struct{}](err)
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
		return Ready(struct{}{})
	}
	fkv, ab, ok := r.kv.first(t.schedByTime()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	kv, found := fkv.Get()
	if !found {
		return Fault[struct{}](fmt.Errorf("stream %d has a tenant with %d scheduled events and no event in its index by visible_at", s.id, t.stats.ScheduledCount))
	}
	_, _, at, nextSeq, err := streamkey.DecodeStreamSchedByTimeKey(kv.Key)
	if err != nil {
		return Fault[struct{}](err)
	}
	t.stats.NextScheduledAt, t.stats.NextScheduledSeq = at, nextSeq
	r.putSched(s, t)
	return Ready(struct{}{})
}

// addVisible writes the keys of a visible event of t, a tenant of s, with
// the sequence number seq and the visible_at visibleAt, and counts it.
func (r *streamRun) addVisible(s *runStream, t *runTenant, seq uint64, visibleAt ids.EpochMicros, ev streamkey.StreamByVisibleAtValue) Step[struct{}] {
	st, tenant := s.id, t.tenant
	bySeq, err := streamkey.StreamBySeqKey(st, tenant, seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamByEmittedAtKey(st, tenant, ev.EmittedAt, seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	byVisible, err := streamkey.StreamByVisibleAtKey(st, tenant, visibleAt, seq)
	if err != nil {
		return Fault[struct{}](err)
	}
	seqValue := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt})
	visibleValue := streamkey.EncodeStreamByVisibleAtValue(ev)
	r.putEvent(t, bySeq, seqValue)
	r.putEvent(t, byEmitted, streamkey.EncodeStreamByEmittedAtValue(streamkey.StreamByEmittedAtValue{StreamEventRef: ev.StreamEventRef, VisibleAt: visibleAt}))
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
func (r *streamRun) becomeVisible(s *runStream, t *runTenant, seq uint64, visibleAt ids.EpochMicros, ev streamkey.StreamByVisibleAtValue) Step[struct{}] {
	if _, ok := queueOf(r.con.set, s.id); !ok {
		return r.addVisible(s, t, seq, visibleAt, ev)
	}
	return r.routeQueue(s, t, ev.EventID, consumerkey.ConsumerEvent{
		StreamEventRef: ev.StreamEventRef, Seq: seq, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt,
		OrderingKey: ev.OrderingKey,
	})
}

// addScheduled writes the keys of the scheduled event ev of t, a tenant of
// s, with the event ID id, and counts it.
func (r *streamRun) addScheduled(s *runStream, t *runTenant, id [16]byte, ev streamkey.StreamScheduled) error {
	st, tenant := s.id, t.tenant
	byID, err := streamkey.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		return err
	}
	byTime, err := streamkey.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		return err
	}
	bySeq, err := streamkey.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		return err
	}
	byEmitted, err := streamkey.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		return err
	}
	idValue := streamkey.EncodeStreamEventIDValue(id)
	if name, ok := ev.Name.Get(); ok && !defectOn(defectNameNotHeld) {
		byName, err := streamkey.StreamSchedByNameKey(st, tenant, name)
		if err != nil {
			return err
		}
		r.putEvent(t, byName, idValue)
	}
	r.putEvent(t, byID, streamkey.EncodeStreamScheduled(ev))
	r.putEvent(t, byTime, idValue)
	r.putEvent(t, bySeq, idValue)
	r.putEvent(t, byEmitted, idValue)
	t.schedByTime().Insert(byTime, idValue)
	r.leave(DeadlineScheduled, ev.VisibleAt)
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
	return nil
}

// finish moves the key of each tenant whose event at its lowest position
// the run deleted to the lowest position of its events that remain: the
// lower of the first visible event and the first scheduled event by
// sequence number, because the positions of the events of a tenant grow
// with their sequence numbers.
func (r *streamRun) finish() Step[struct{}] {
	for _, s := range r.str.streams {
		for _, t := range s.tenants {
			if !t.minPosDirty {
				continue
			}
			pos, ab, ok := r.lowestPos(s, t).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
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
	return Ready(struct{}{})
}

// lowestPos returns the lowest position of the events of t, a tenant of s
// with events.
func (r *streamRun) lowestPos(s *runStream, t *runTenant) Step[uint64] {
	pos := uint64(math.MaxUint64)
	if _, queue := queueOf(r.con.set, s.id); queue && t.stats.VisibleCount > 0 {
		low, ab, ok := r.lowestQueued(s, t).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		pos = low
	} else if t.stats.VisibleCount > 0 {
		fkv, ab, ok := r.kv.first(t.bySeq()).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		kv, found := fkv.Get()
		if !found {
			return Fault[uint64](fmt.Errorf("stream %d has a tenant with %d visible events and no event by sequence number", s.id, t.stats.VisibleCount))
		}
		v, err := streamkey.DecodeStreamBySeqValue(kv.Value)
		if err != nil {
			return Fault[uint64](fmt.Errorf("stream %d: %w", s.id, err))
		}
		pos = v.Pos
	}
	if t.stats.ScheduledCount > 0 {
		fkv, ab, ok := r.kv.first(t.schedBySeq()).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		kv, found := fkv.Get()
		if !found {
			return Fault[uint64](fmt.Errorf("stream %d has a tenant with %d scheduled events and no event by sequence number", s.id, t.stats.ScheduledCount))
		}
		id, err := streamkey.DecodeStreamEventIDValue(kv.Value)
		if err != nil {
			return Fault[uint64](fmt.Errorf("stream %d: %w", s.id, err))
		}
		sev, ab, ok := r.scheduledEvent(s, t, id).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		ev, found := sev.Get()
		if !found {
			return Fault[uint64](fmt.Errorf("stream %d has a scheduled event by sequence number with no key by event ID", s.id))
		}
		pos = min(pos, ev.Pos)
	}
	return Ready(pos)
}

// lowestQueued returns the lowest position of the events of t, a tenant of
// the Queue s, that the Queue holds: the first of its events that are not
// settled by sequence number.
func (r *streamRun) lowestQueued(s *runStream, t *runTenant) Step[uint64] {
	c, step := r.consumerOf(s.id, s.id)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	if !found {
		return Fault[uint64](fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", s.id))
	}
	ct, ab, ok := r.ctenant(c, t.tenant).Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	fkv, ab, ok := r.kv.first(ct.unsettled(consumerkey.BandInStream)).Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	kv, found := fkv.Get()
	if !found {
		return Fault[uint64](fmt.Errorf("queue %d has a tenant with %d events and no event that is not settled", s.id, t.stats.VisibleCount))
	}
	u, err := consumerkey.DecodeConsumerUnsettled(kv.Value)
	if err != nil {
		return Fault[uint64](fmt.Errorf("queue %d: %w", s.id, err))
	}
	return Ready(u.Pos)
}
