package adjudicator

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/outbox"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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
	if (len(streams) > 0 || slices.ContainsFunc(req.StreamOps, outbox.UsesOutbox)) && read == nil {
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
	return c.outbox(op, outbox.CheckEmit(op))
}

func (c *opCheck) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	err := outbox.CheckDeliver(op)
	if err == nil {
		if lerr := checkEmit(commitrequest.StreamEmit{Limits: op.Limits}); lerr != nil {
			err = fmt.Errorf("delivers to a target %w", lerr)
		}
	}
	return c.outbox(op, err)
}

func (c *opCheck) VisitOutboxAck(op commitrequest.OutboxAck) error {
	return c.outbox(op, outbox.CheckAck(op))
}

func (c *opCheck) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	err := outbox.CheckTenant(op.Dst)
	if err == nil {
		err = outbox.CheckCount(len(op.EventIDs), commitrequest.MaxOutboxEvents)
	}
	return c.outbox(op, err)
}

func (c *opCheck) VisitOutboxClearPendingRetire(op commitrequest.OutboxClearPendingRetire) error {
	return c.outbox(op, outbox.CheckTenant(op.Dst))
}

func (c *opCheck) VisitOutboxDiscard(op commitrequest.OutboxDiscard) error {
	return c.outbox(op, outbox.CheckDiscard(op))
}

func (c *opCheck) VisitOutboxDrop(op commitrequest.OutboxDrop) error {
	return c.outbox(op, outbox.CheckDrop(op))
}

func (c *opCheck) VisitOutboxRecordCutoff(op commitrequest.OutboxRecordCutoff) error {
	if op.OriginShardID == "" {
		return c.outbox(op, errors.New("names no sender shard"))
	}
	return c.outbox(op, outbox.CheckTenant(op.Dst))
}

func (c *opCheck) VisitOutboxSweep(op commitrequest.OutboxSweep) error { return c.outbox(op, nil) }

func (c *opCheck) VisitTenantPurge(op commitrequest.TenantPurge) error {
	if err := outbox.CheckTenantPurge(op); err != nil {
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
		!slices.ContainsFunc(req.StreamOps, outbox.UsesOutbox) {
		return nil
	}
	l := newStreamLoads()
	l.streams = streams
	for _, id := range streams {
		l.kv.WantWindow(streamkey.StreamShardSchedSpan(id), streamWindow)
	}
	w := opWants{l: l.kv}
	for _, op := range req.StreamOps {
		// No method of opWants fails.
		_ = op.AcceptStreamOp(w)
	}
	return l
}

// opWants adds to l what each operation that it visits reads first. Its
// methods return no error.
type opWants struct{ l *kvstage.Loads }

// tenant adds the counts of the stream s and of its tenant.
func (w opWants) tenant(s ids.ObjectID, tenant keyspace.Tenant) {
	w.l.WantPoint(streamkey.StreamShardStatsKey(s))
	if key, err := streamkey.StreamTenantStatsKey(s, tenant); err == nil {
		w.l.WantPoint(key)
	}
}

// scheduled adds the counts of the stream s and of the tenant, and the
// scheduled event of the tenant with the event ID id.
func (w opWants) scheduled(s ids.ObjectID, tenant keyspace.Tenant, id [16]byte) {
	w.tenant(s, tenant)
	if key, err := streamkey.StreamSchedByIDKey(s, tenant, id); err == nil {
		w.l.WantPoint(key)
	}
}

func (w opWants) VisitStreamEmit(op commitrequest.StreamEmit) error {
	l := w.l
	s, tenant := op.Stream, tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
	w.tenant(s, tenant)
	l.WantPoint(streamkey.StreamEndKey(s))
	lim := op.Limits
	if lim.MaxAge.IsSome() || (lim.DropOldest && lim.MaxSize.IsSome()) {
		l.WantWindow(streamkey.StreamShardAgeSpan(s), streamWindow)
	}
	if lim.DropOldest && lim.MaxSizePerTenant.IsSome() && tenant.HasTenant() {
		if span, err := streamkey.StreamByVisibleAtSpan(s, tenant); err == nil {
			l.WantWindow(span, streamWindow)
		}
	}
	if op.Event.HasName {
		if key, err := streamkey.StreamSchedByNameKey(s, tenant, op.Event.Name); err == nil {
			l.WantPoint(key)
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
	w.l.WantPoint(streamkey.StreamShardStatsKey(op.Stream))
	w.l.WantWindow(streamkey.StreamShardAgeSpan(op.Stream), streamWindow)
	return nil
}

func (w opWants) VisitStreamPromote(op commitrequest.StreamPromote) error {
	w.l.WantPoint(streamkey.StreamShardStatsKey(op.Stream))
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
	w.l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	return nil
}

func (w opWants) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	l, tenant := w.l, op.Tenant
	l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	if key, err := consumerkey.ConsumerTenantStatsKey(op.Consumer, tenant); err == nil {
		l.WantPoint(key)
	}
	for _, b := range bands {
		if key, err := consumerkey.ConsumerActiveKey(op.Consumer, tenant, b, op.EventID); err == nil {
			l.WantPoint(key)
		}
	}
	return nil
}

func (w opWants) VisitConsumerExpire(op commitrequest.ConsumerExpire) error {
	w.l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
	return nil
}

func (w opWants) VisitConsumerBackfill(op commitrequest.ConsumerBackfill) error {
	w.l.WantPoint(consumerkey.ConsumerShardMetaKey(op.Consumer))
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
	w.l.WantPoint(streamkey.StreamShardStatsKey(s))
	w.l.WantPoint(streamkey.StreamEndKey(s))
	wantDLQ(w.l, op.Consumer, tenant, nil)
	return nil
}

func (w opWants) VisitScheduleFire(op commitrequest.ScheduleFire) error {
	w.l.WantPoint(streamkey.ScheduleStateKey(op.Schedule))
	w.l.WantPoint(streamkey.StreamShardStatsKey(op.Schedule))
	return nil
}

func (w opWants) VisitScheduleLiquidate(op commitrequest.ScheduleLiquidate) error {
	w.l.WantPoint(streamkey.ScheduleStateKey(op.Schedule))
	return nil
}

func (w opWants) VisitOutboxEmit(commitrequest.OutboxEmit) error { return nil }

func (w opWants) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	outbox.WantDeliver(w.l, op, &streamDecider{})
	if op.Limits.MaxAge.IsSome() || (op.Limits.DropOldest && op.Limits.MaxSize.IsSome()) {
		w.l.WantWindow(streamkey.StreamShardAgeSpan(logentry.StreamID(op.Group.Target)), streamWindow)
	}
	return nil
}

func (w opWants) VisitOutboxAck(op commitrequest.OutboxAck) error {
	outbox.WantAck(w.l, op)
	return nil
}

func (w opWants) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	outbox.WantRetireDedup(w.l, op)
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
	outbox.WantTenantPurge(w.l, op)
	return nil
}

// wantDLQ adds to l what an operation on the events items of the DLQ of the
// Consumer c for the tenant reads first: the state of the Consumer on the
// shard, the counts of the tenant, and the key of each event.
func wantDLQ(l *kvstage.Loads, c ids.ObjectID, tenant keyspace.Tenant, items []commitrequest.DeadLetter) {
	l.WantPoint(consumerkey.ConsumerShardMetaKey(c))
	if key, err := consumerkey.ConsumerTenantStatsKey(c, tenant); err == nil {
		l.WantPoint(key)
	}
	for _, it := range items {
		if key, err := consumerkey.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID); err == nil {
			l.WantPoint(key)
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

// streamDecider holds per-run Stream and Queue state and implements
// outbox.DeliverTarget.
type streamDecider struct {
	kv           *kvstage.Stage
	now          ids.EpochMicros
	at           time.Time
	set          ConsumerSet
	con          *consumerDecider
	leave        func(DeadlineKind, ids.EpochMicros)
	leaveExpiry  func(commitrequest.StreamLimits, ids.EpochMicros)
	setMore      func(bool)
	blockingTick func(ids.ObjectID, [16]byte, uint64) kvstage.Step[struct{}]

	streams []*runStream
	byID    map[logentry.StreamID]*runStream
	// dropped and expired say that the run deletes the oldest events of a
	// stream to make room for an event, and the events that are too old.
	dropped, expired bool
	emits            []commitrequest.AssignedEmit
}

var _ outbox.DeliverTarget = (*streamDecider)(nil)

// allocatedEvent holds the sequence number and stream-layer reference
// allocated for an appended event.
type allocatedEvent struct {
	seq uint64
	ref streamkey.StreamEventRef
}

// OutboxPaused reports whether PAUSE OUTBOX pauses outbox delivery.
func (d *streamDecider) OutboxPaused() bool { return d.set.OutboxPaused() }

// ReceiverFenced reports whether dst is fenced.
func (d *streamDecider) ReceiverFenced(dst keyspace.Tenant) bool { return d.con.fenced(dst) }

// WantTarget records the Stream/Queue target keys for preload.
func (*streamDecider) WantTarget(loads *kvstage.Loads, id logentry.StreamID, tn keyspace.Tenant) {
	loads.WantPoint(streamkey.StreamShardStatsKey(id))
	loads.WantPoint(streamkey.StreamEndKey(id))
	if key, err := streamkey.StreamTenantStatsKey(id, tn); err == nil {
		loads.WantPoint(key)
	}
}

// CheckCapacity preloads target state, checks target kind against the
// catalog, and reports how many leading events of check.Sizes fit.
func (d *streamDecider) CheckCapacity(id logentry.StreamID, queue bool, tn keyspace.Tenant, check outbox.TargetCheck) kvstage.Step[outbox.TargetRoom] {
	s := d.stream(id)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[outbox.TargetRoom]()
	}
	if _, ab, ok := kvstage.Gather(&initG, d.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[outbox.TargetRoom]()
	}
	t, ab, ok := kvstage.Gather(&initG, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[outbox.TargetRoom]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[outbox.TargetRoom]()
	}
	if c, isQueue := queueOf(d.set, s.id); isQueue != queue || c.Limits.IsSchedule {
		return kvstage.Fault[outbox.TargetRoom](fmt.Errorf("an OutboxDeliver to the stream %d says that it is a queue: %v, and the catalog of the request says %v", s.id, queue, isQueue))
	}
	if len(check.Sizes) == 0 {
		return kvstage.Ready(outbox.TargetRoom{})
	}
	fit := d.deliveryFits(s, t, check.Limits, check.Sizes)
	if check.RejectWhenZero && fit == 0 {
		return kvstage.Fault[outbox.TargetRoom](d.deliveryFull(s, t, check.Limits, check.Name, check.Sizes[0]))
	}
	return kvstage.Ready(outbox.TargetRoom{Fit: fit})
}

// AppendDelivered stores item into target id for receiver tn, making room
// when DropOldest is enabled, and returns its assigned sequence number.
func (d *streamDecider) AppendDelivered(id logentry.StreamID, _ bool, tn keyspace.Tenant, item outbox.DeliveredEvent) kvstage.Step[uint64] {
	s := d.stream(id)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[uint64]()
	}
	if _, ab, ok := kvstage.Gather(&initG, d.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[uint64]()
	}
	t, ab, ok := kvstage.Gather(&initG, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[uint64]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[uint64]()
	}
	ev, lim := item.Event, item.Limits
	size := ev.Size()
	if !defectOn(defectIgnoresMaxSize) {
		tenantBytes := func() uint64 { _, b := t.stats.Events(); return b }
		for lim.DropOldest && lim.MaxSizePerTenant.IsSome() && t.tenant.HasTenant() && t.stats.VisibleCount > 0 && !fitsLimit(tenantBytes(), size, lim.MaxSizePerTenant) {
			if _, ab, ok := d.removeOldest(s, t).Unwrap(); !ok {
				return ab.Into[uint64]()
			}
			d.dropped = true
		}
		shardBytes := func() uint64 { _, b := s.shard.Events(); return b }
		for lim.DropOldest && lim.MaxSize.IsSome() && s.shard.VisibleCount > 0 && !fitsLimit(shardBytes(), size, lim.MaxSize) {
			u, _, step := d.oldestTenant(s)
			found, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[uint64]()
			}
			if !found {
				return kvstage.Fault[uint64](fmt.Errorf("stream %d has %d visible events on the shard, and no oldest visible event of a tenant", s.id, s.shard.VisibleCount))
			}
			if _, ab, ok := d.removeOldest(s, u).Unwrap(); !ok {
				return ab.Into[uint64]()
			}
			d.dropped = true
		}
	}
	emittedAt := ids.EpochMicros(ev.EmittedAt)
	wasLive := t.live()
	ref, err := d.place(s, &ev, emittedAt, d.now)
	if err != nil {
		return kvstage.Fault[uint64](err)
	}
	visible := streamkey.StreamByVisibleAtValue{
		StreamEventRef: ref, EmittedAt: emittedAt, EventID: ev.EventID,
		OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey),
	}
	if _, ab, ok := d.becomeVisible(s, t, ev.Seq, d.now, visible).Unwrap(); !ok {
		return ab.Into[uint64]()
	}
	d.leaveExpiry(lim, d.now)
	d.added(s, t, wasLive, ref.Pos)
	return kvstage.Ready(ev.Seq)
}

// deliveryFits returns how many leading events of sizes fit under lim.
func (d *streamDecider) deliveryFits(s *runStream, t *runTenant, lim commitrequest.StreamLimits, sizes []uint64) int {
	if defectOn(defectIgnoresMaxSize) {
		return len(sizes)
	}
	_, tenantUsed := t.stats.Events()
	_, shardUsed := s.shard.Events()
	if lim.DropOldest {
		tenantUsed, shardUsed = t.stats.ScheduledBytes, s.shard.ScheduledBytes
	}
	perTenant := t.tenant.HasTenant()
	for i, size := range sizes {
		if perTenant && !fitsLimit(tenantUsed, size, lim.MaxSizePerTenant) || !fitsLimit(shardUsed, size, lim.MaxSize) {
			return i
		}
		if !lim.DropOldest {
			tenantUsed += size
			shardUsed += size
		}
	}
	return len(sizes)
}

// deliveryFull returns the quota or buffer error when the first event of a
// delivery does not fit in s for t.
func (d *streamDecider) deliveryFull(s *runStream, t *runTenant, lim commitrequest.StreamLimits, name string, size uint64) error {
	kind, objectType := limitsKind(lim)
	//msgcheck:allow the type and the name of an object are allowed in an error
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, name)}
	_, used := t.stats.Events()
	if lim.DropOldest {
		used = t.stats.ScheduledBytes
	}
	if most, ok := lim.MaxSizePerTenant.Get(); ok && t.tenant.HasTenant() && !fits(used, size, most) {
		testport.Scene(sceneTenantQuotaRejected)
		//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
		return dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the receiver tenant has %d bytes of events in the %s %s that it cannot delete, and an event of EMIT ASYNC INTO of %d bytes would pass the max_size_per_tenant of %d bytes", used, kind, name, size, most), meta...)
	}
	_, used = s.shard.Events()
	if lim.DropOldest {
		used = s.shard.ScheduledBytes
	}
	most, _ := lim.MaxSize.Get()
	testport.Scene(sceneStreamFullRejected)
	//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
	return dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard that it cannot delete, and an event of EMIT ASYNC INTO of %d bytes would pass its max_size of %d bytes", kind, name, used, size, most), meta...)
}

// PreloadAllocSeq gathers the shard stats and stream end needed by AllocSeq.
func (d *streamDecider) PreloadAllocSeq(id logentry.StreamID) kvstage.Step[struct{}] {
	s := d.stream(id)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&initG, d.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	return initG.Done()
}

// AllocSeq allocates the next sequence number and stream-layer position for
// ev without indexing it into visible or scheduled indexes (used by DLQ insert).
func (d *streamDecider) AllocSeq(id logentry.StreamID, ev *logentry.StreamEvent) kvstage.Step[allocatedEvent] {
	if _, ab, ok := d.PreloadAllocSeq(id).Unwrap(); !ok {
		return ab.Into[allocatedEvent]()
	}
	s := d.stream(id)
	seq := s.shard.NextSeq
	if seq == math.MaxUint64 {
		return kvstage.Fault[allocatedEvent](dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the stream has given every sequence number up to the limit of %d on the shard, so it takes no more events", uint64(math.MaxUint64))))
	}
	if s.end == math.MaxUint64 {
		return kvstage.Fault[allocatedEvent](fmt.Errorf("stream %d has given every position of the stream layer", s.id))
	}
	ev.Seq, ev.EmittedAt, ev.VisibleAt = seq, int64(d.now), int64(d.now)
	record, err := logentry.EncodeStreamEvent(*ev)
	if err != nil {
		return kvstage.Fault[allocatedEvent](err)
	}
	pos := s.end
	s.end++
	s.events = append(s.events, record)
	s.shard.NextSeq = seq + 1
	s.shardDirty = true
	d.emits = append(d.emits, commitrequest.AssignedEmit{EventID: ev.EventID, Seq: seq, EmittedAt: d.at, VisibleAt: d.at})
	return kvstage.Ready(allocatedEvent{seq: seq, ref: streamkey.StreamEventRef{Pos: pos, Size: uint32(ev.Size())}})
}

// QueueEnter records that ev returned to Queue id from its DLQ.
func (d *streamDecider) QueueEnter(id logentry.StreamID, tn keyspace.Tenant, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	s := d.stream(id)
	var g kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&g, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := kvstage.Gather(&g, d.tenant(s, tn))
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
		d.kv.Put(minPosKey(s, st), st.part, false)
	case ev.Pos < st.stats.MinLivePos:
		d.kv.Del(minPosKey(s, st))
		st.stats.MinLivePos = ev.Pos
		d.kv.Put(minPosKey(s, st), st.part, false)
	}
	d.putStats(st)
	return kvstage.Ready(struct{}{})
}

// QueueLeave records that ev left Queue id and deletes its position when
// deletePos is true.
func (d *streamDecider) QueueLeave(id logentry.StreamID, tn keyspace.Tenant, ev consumerkey.ConsumerEvent, deletePos bool) kvstage.Step[struct{}] {
	s := d.stream(id)
	var g kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&g, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := kvstage.Gather(&g, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	if st.stats.VisibleCount == 0 || st.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		return kvstage.Fault[struct{}](fmt.Errorf("queue %d takes away an event of %d bytes, and its counts do not hold it", id, size))
	}
	st.stats.VisibleCount--
	st.stats.VisibleBytes -= size
	s.shard.VisibleCount--
	s.shard.VisibleBytes -= size
	s.shardDirty = true
	if deletePos {
		s.deleted = append(s.deleted, ev.Pos)
	}
	d.gone(s, st, ev.Pos)
	return kvstage.Ready(struct{}{})
}

// QueueFits checks whether size more bytes fit in Queue id for tenant tn.
func (d *streamDecider) QueueFits(id logentry.StreamID, tn keyspace.Tenant, name string, lim commitrequest.StreamLimits, size uint64) kvstage.Step[struct{}] {
	s := d.stream(id)
	var g kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&g, d.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	st, ab, ok := kvstage.Gather(&g, d.tenant(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	kind, objectType := limitsKind(lim)
	//msgcheck:allow the type and the name of the queue or the schedule name an object, which an error can hold
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, name)}
	if _, b := st.stats.Events(); tn.HasTenant() && !fitsLimit(b, size, lim.MaxSizePerTenant) {
		most, _ := lim.MaxSizePerTenant.Get()
		//msgcheck:allow the name of the queue names an object, which an error can hold
		return kvstage.Fault[struct{}](dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the tenant has %d bytes of events in the queue %s, and %d bytes more would pass its max_size_per_tenant of %d bytes", b, name, size, most), meta...))
	}
	if _, b := s.shard.Events(); !fitsLimit(b, size, lim.MaxSize) {
		most, _ := lim.MaxSize.Get()
		//msgcheck:allow the kind and the name of the queue or the schedule name an object, which an error can hold
		return kvstage.Fault[struct{}](dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard, and %d bytes more would pass its max_size of %d bytes", kind, name, b, size, most), meta...))
	}
	return kvstage.Ready(struct{}{})
}

// FreePos deletes ev.Pos from stream sid when neither the stream nor any
// other consumer holds it.
func (d *streamDecider) FreePos(cid ids.ObjectID, sid logentry.StreamID, queue bool, tn keyspace.Tenant, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	s := d.stream(sid)
	if !queue {
		bySeq, err := streamkey.StreamBySeqKey(s.id, tn, ev.Seq)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		val, ab, ok := d.kv.Lookup(bySeq).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if val.IsSome() {
			return kvstage.Ready(struct{}{})
		}
		held, ab, ok := d.con.otherConsumerHolds(cid, sid, tn, ev.Pos).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if held {
			return kvstage.Ready(struct{}{})
		}
	}
	s.deleted = append(s.deleted, ev.Pos)
	return kvstage.Ready(struct{}{})
}

func (d *streamDecider) ensureStream(id logentry.StreamID) { _ = d.stream(id) }

func (d *streamDecider) shardEvents(id logentry.StreamID) kvstage.Step[uint64] {
	s := d.stream(id)
	if _, ab, ok := d.shardStats(s).Unwrap(); !ok {
		return ab.Into[uint64]()
	}
	_, used := s.shard.Events()
	return kvstage.Ready(used)
}

func (d *streamDecider) streamTenant(id logentry.StreamID, tenant keyspace.Tenant) kvstage.Step[*runTenant] {
	return d.tenant(d.stream(id), tenant)
}

func (d *streamDecider) lastEmit() commitrequest.AssignedEmit {
	return d.emits[len(d.emits)-1]
}

// mutations returns the stream-layer mutations and dirty shard stats puts.
func (d *streamDecider) mutations() []logentry.Mutation {
	var out []logentry.Mutation
	for _, s := range d.streams {
		if s.shardDirty {
			out = append(out, logentry.TablePut{Key: streamkey.StreamShardStatsKey(s.id), Value: streamkey.EncodeStreamShardStats(s.shard)})
		}
	}
	for _, s := range d.streams {
		if len(s.events) > 0 {
			out = append(out, logentry.StreamAppend{Stream: s.id, Position: s.firstPos, Events: s.events})
		}
		if len(s.deleted) > 0 {
			out = append(out, logentry.StreamDelete{Stream: s.id, Ranges: positionRanges(s.deleted)})
		}
	}
	return out
}

// stream returns the state of the stream id in the run.
func (d *streamDecider) stream(id logentry.StreamID) *runStream {
	if s, ok := d.byID[id]; ok {
		return s
	}
	s := &runStream{
		id:     id,
		ages:   kvcache.NewWindow(streamkey.StreamShardAgeSpan(id)),
		scheds: kvcache.NewWindow(streamkey.StreamShardSchedSpan(id)),
		byPart: map[string]*runTenant{},
	}
	d.byID[id] = s
	d.streams = append(d.streams, s)
	return s
}

// shardStats gives s the counts of the stream on the shard, and streamEnd
// its end.
func (d *streamDecider) shardStats(s *runStream) kvstage.Step[struct{}] {
	if s.shardLoaded {
		return kvstage.Ready(struct{}{})
	}
	val, ab, ok := d.kv.Point(streamkey.StreamShardStatsKey(s.id)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	s.shard = streamkey.StreamShardStats{NextSeq: 1}
	if value, found := val.Get(); found {
		st, err := streamkey.DecodeStreamShardStats(value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("stream %d: %w", s.id, err))
		}
		s.shard = st
	}
	s.shardLoaded = true
	return kvstage.Ready(struct{}{})
}

func (d *streamDecider) streamEnd(s *runStream) kvstage.Step[struct{}] {
	if s.endLoaded {
		return kvstage.Ready(struct{}{})
	}
	val, ab, ok := d.kv.Point(streamkey.StreamEndKey(s.id)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	end, err := decodeStreamEnd(val)
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("stream %d: %w", s.id, err))
	}
	s.end, s.firstPos, s.endLoaded = end, end, true
	return kvstage.Ready(struct{}{})
}

// tenant returns the state of the tenant of s in the run, with its counts.
func (d *streamDecider) tenant(s *runStream, tenant keyspace.Tenant) kvstage.Step[*runTenant] {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return kvstage.Fault[*runTenant](err)
	}
	t, found := s.byPart[string(part)]
	if !found {
		if t, err = newRunTenant(s.id, tenant, part); err != nil {
			return kvstage.Fault[*runTenant](err)
		}
		s.byPart[string(part)] = t
		s.tenants = append(s.tenants, t)
	}
	if t.loaded {
		return kvstage.Ready(t)
	}
	val, ab, ok := d.kv.Point(t.statsKey).Unwrap()
	if !ok {
		return ab.Into[*runTenant]()
	}
	if value, found := val.Get(); found {
		st, err := streamkey.DecodeStreamTenantStats(value)
		if err != nil {
			return kvstage.Fault[*runTenant](fmt.Errorf("stream %d: %w", s.id, err))
		}
		t.stats, t.has = st, true
	}
	t.loaded = true
	return kvstage.Ready(t)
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
func (d *streamDecider) putEvent(t *runTenant, key, value []byte) {
	t.stage(key)
	d.kv.PutConflict(key, value, true)
}

func (d *streamDecider) delEvent(t *runTenant, key []byte) {
	if d.kv.DelConflict(key) {
		t.stage(key)
	}
}

// putStats writes the counts of t.
func (d *streamDecider) putStats(t *runTenant) {
	t.statsDirty = true
	t.stage(t.statsKey)
	d.kv.Put(t.statsKey, streamkey.EncodeStreamTenantStats(t.stats), false)
}

// putAge writes the key of t among the oldest visible events of s, and
// dropAge deletes it.
func (d *streamDecider) putAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.Insert(key, t.part)
	d.kv.Put(key, t.part, false)
}

func (d *streamDecider) dropAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.Remove(key)
	d.kv.Del(key)
}

// putSched writes the key of t among the next scheduled events of s, and
// dropSched deletes it.
func (d *streamDecider) putSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.Insert(key, t.part)
	d.kv.Put(key, t.part, false)
}

func (d *streamDecider) dropSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.Remove(key)
	d.kv.Del(key)
}

// emptied deletes the counts of t, and its key among the lowest positions
// of s, after the run deleted the last event of t.
func (d *streamDecider) emptied(s *runStream, t *runTenant) {
	d.kv.Del(minPosKey(s, t))
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, streamkey.StreamTenantStats{}, true
	if d.kv.Del(t.statsKey) {
		t.stage(t.statsKey)
	}
}

// gone records that the event at the position pos of t, a tenant of s,
// is no longer live.
func (d *streamDecider) gone(s *runStream, t *runTenant, pos uint64) {
	if !t.live() {
		d.emptied(s, t)
		return
	}
	if pos == t.stats.MinLivePos {
		t.minPosDirty = true
	}
	d.putStats(t)
}

// removeVisible deletes the visible event ev of t, a tenant of s, and its
// position in the Stream layer when deletePos is true. It moves the key of t
// among the oldest visible events of s when ev was the oldest.
func (d *streamDecider) removeVisible(s *runStream, t *runTenant, ev consumerkey.ConsumerEvent, deletePos bool) kvstage.Step[struct{}] {
	if _, ab, ok := d.shardStats(s).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	if t.stats.VisibleCount == 0 || t.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		return kvstage.Fault[struct{}](fmt.Errorf("stream %d deletes a visible event of %d bytes, and its counts do not hold it", s.id, size))
	}
	byVisible, err := streamkey.StreamByVisibleAtKey(s.id, t.tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	bySeq, err := streamkey.StreamBySeqKey(s.id, t.tenant, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamByEmittedAtKey(s.id, t.tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	t.byVisible().Remove(byVisible)
	t.bySeq().Remove(bySeq)
	d.delEvent(t, byVisible)
	d.delEvent(t, bySeq)
	d.delEvent(t, byEmitted)
	if deletePos {
		s.deleted = append(s.deleted, ev.Pos)
	}
	s.shard.VisibleCount--
	s.shard.VisibleBytes -= size
	s.shardDirty = true

	oldest := ev.VisibleAt == t.stats.OldestVisibleAt && ev.Seq == t.stats.OldestVisibleSeq
	if oldest {
		d.dropAge(s, t)
	}
	t.stats.VisibleCount--
	t.stats.VisibleBytes -= size
	if oldest {
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = 0, 0
		if t.stats.VisibleCount > 0 {
			fnext, ab, ok := d.kv.First(t.byVisible()).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			next, found := fnext.Get()
			if !found {
				return kvstage.Fault[struct{}](fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount))
			}
			_, _, at, nextSeq, err := streamkey.DecodeStreamByVisibleAtKey(next.Key)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = at, nextSeq
			d.putAge(s, t)
		}
	}
	d.gone(s, t, ev.Pos)
	return kvstage.Ready(struct{}{})
}

// scheduledEvent returns the scheduled event of t, a tenant of s, with the
// event ID id, after the changes of the run.
func (d *streamDecider) scheduledEvent(s *runStream, t *runTenant, id [16]byte) kvstage.Step[opt.Val[streamkey.StreamScheduled]] {
	key, err := streamkey.StreamSchedByIDKey(s.id, t.tenant, id)
	if err != nil {
		return kvstage.Fault[opt.Val[streamkey.StreamScheduled]](err)
	}
	val, ab, ok := d.kv.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[opt.Val[streamkey.StreamScheduled]]()
	}
	v, found := val.Get()
	if !found {
		return kvstage.Ready(opt.None[streamkey.StreamScheduled]())
	}
	ev, err := streamkey.DecodeStreamScheduled(v)
	if err != nil {
		return kvstage.Fault[opt.Val[streamkey.StreamScheduled]](fmt.Errorf("stream %d: %w", s.id, err))
	}
	return kvstage.Ready(opt.Some(ev))
}

// unschedule deletes the keys of the scheduled event ev of t, a tenant of s,
// with the event ID id, and moves the key of t among the next scheduled
// events of s when ev was the next one.
func (d *streamDecider) unschedule(s *runStream, t *runTenant, id [16]byte, ev streamkey.StreamScheduled) kvstage.Step[struct{}] {
	size := uint64(ev.Size)
	if t.stats.ScheduledCount == 0 || t.stats.ScheduledBytes < size || s.shard.ScheduledCount == 0 || s.shard.ScheduledBytes < size {
		return kvstage.Fault[struct{}](fmt.Errorf("stream %d deletes a scheduled event of %d bytes, and its counts do not hold it", s.id, size))
	}
	st, tenant := s.id, t.tenant
	byID, err := streamkey.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byTime, err := streamkey.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	bySeq, err := streamkey.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if name, ok := ev.Name.Get(); ok {
		byName, err := streamkey.StreamSchedByNameKey(st, tenant, name)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.delEvent(t, byName)
	}
	d.delEvent(t, byID)
	d.delEvent(t, byTime)
	d.delEvent(t, bySeq)
	d.delEvent(t, byEmitted)
	t.schedByTime().Remove(byTime)
	t.schedBySeq().Remove(bySeq)
	s.shard.ScheduledCount--
	s.shard.ScheduledBytes -= size
	s.shardDirty = true

	next := t.stats.NextScheduledAt == ev.VisibleAt && t.stats.NextScheduledSeq == ev.Seq
	if next {
		d.dropSched(s, t)
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = 0, 0
	}
	t.stats.ScheduledCount--
	t.stats.ScheduledBytes -= size
	if !next || t.stats.ScheduledCount == 0 {
		return kvstage.Ready(struct{}{})
	}
	fkv, ab, ok := d.kv.First(t.schedByTime()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	kv, found := fkv.Get()
	if !found {
		return kvstage.Fault[struct{}](fmt.Errorf("stream %d has a tenant with %d scheduled events and no event in its index by visible_at", s.id, t.stats.ScheduledCount))
	}
	_, _, at, nextSeq, err := streamkey.DecodeStreamSchedByTimeKey(kv.Key)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	t.stats.NextScheduledAt, t.stats.NextScheduledSeq = at, nextSeq
	d.putSched(s, t)
	return kvstage.Ready(struct{}{})
}

// addVisible writes the keys of a visible event of t, a tenant of s, with
// the sequence number seq and the visible_at visibleAt, and counts it.
func (d *streamDecider) addVisible(s *runStream, t *runTenant, seq uint64, visibleAt ids.EpochMicros, ev streamkey.StreamByVisibleAtValue) kvstage.Step[struct{}] {
	st, tenant := s.id, t.tenant
	bySeq, err := streamkey.StreamBySeqKey(st, tenant, seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byEmitted, err := streamkey.StreamByEmittedAtKey(st, tenant, ev.EmittedAt, seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byVisible, err := streamkey.StreamByVisibleAtKey(st, tenant, visibleAt, seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	seqValue := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt})
	visibleValue := streamkey.EncodeStreamByVisibleAtValue(ev)
	d.putEvent(t, bySeq, seqValue)
	d.putEvent(t, byEmitted, streamkey.EncodeStreamByEmittedAtValue(streamkey.StreamByEmittedAtValue{StreamEventRef: ev.StreamEventRef, VisibleAt: visibleAt}))
	d.putEvent(t, byVisible, visibleValue)
	t.bySeq().Insert(bySeq, seqValue)
	t.byVisible().Insert(byVisible, visibleValue)
	size := uint64(ev.Size)
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	older := t.stats.VisibleCount == 0 || visibleAt < t.stats.OldestVisibleAt || (visibleAt == t.stats.OldestVisibleAt && seq < t.stats.OldestVisibleSeq)
	if older {
		if t.stats.VisibleCount > 0 {
			d.dropAge(s, t)
		}
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = visibleAt, seq
		d.putAge(s, t)
	}
	t.stats.VisibleCount++
	t.stats.VisibleBytes += size
	return d.con.routeVisible(s.id, t.tenant, byVisible, ev)
}

// becomeVisible makes the event ev of t, a tenant of s, with the sequence
// number seq, visible at visibleAt: in the indexes of the visible events of
// a Stream, which give it to its Consumers, or straight in the events that
// wait for a delivery by a Queue.
func (d *streamDecider) becomeVisible(s *runStream, t *runTenant, seq uint64, visibleAt ids.EpochMicros, ev streamkey.StreamByVisibleAtValue) kvstage.Step[struct{}] {
	if _, ok := queueOf(d.set, s.id); !ok {
		return d.addVisible(s, t, seq, visibleAt, ev)
	}
	size := uint64(ev.Size)
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	t.stats.VisibleCount++
	t.stats.VisibleBytes += size
	return d.con.enqueueQueueEvent(s.id, t.tenant, ev.EventID, consumerkey.ConsumerEvent{
		StreamEventRef: ev.StreamEventRef, Seq: seq, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt,
		OrderingKey: ev.OrderingKey,
	})
}

// addScheduled writes the keys of the scheduled event ev of t, a tenant of
// s, with the event ID id, and counts it.
func (d *streamDecider) addScheduled(s *runStream, t *runTenant, id [16]byte, ev streamkey.StreamScheduled) error {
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
		d.putEvent(t, byName, idValue)
	}
	d.putEvent(t, byID, streamkey.EncodeStreamScheduled(ev))
	d.putEvent(t, byTime, idValue)
	d.putEvent(t, bySeq, idValue)
	d.putEvent(t, byEmitted, idValue)
	t.schedByTime().Insert(byTime, idValue)
	d.leave(DeadlineScheduled, ev.VisibleAt)
	t.schedBySeq().Insert(bySeq, idValue)
	size := uint64(ev.Size)
	s.shard.ScheduledCount++
	s.shard.ScheduledBytes += size
	s.shardDirty = true
	if t.stats.ScheduledCount == 0 || ev.VisibleAt < t.stats.NextScheduledAt || (ev.VisibleAt == t.stats.NextScheduledAt && ev.Seq < t.stats.NextScheduledSeq) {
		if t.stats.ScheduledCount > 0 {
			d.dropSched(s, t)
		}
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = ev.VisibleAt, ev.Seq
		d.putSched(s, t)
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
func (d *streamDecider) finish() kvstage.Step[struct{}] {
	for _, s := range d.streams {
		for _, t := range s.tenants {
			if !t.minPosDirty {
				continue
			}
			pos, ab, ok := d.lowestPos(s, t).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if pos != t.stats.MinLivePos {
				d.kv.Del(minPosKey(s, t))
				t.stats.MinLivePos = pos
				d.kv.Put(minPosKey(s, t), t.part, false)
				d.putStats(t)
			}
			t.minPosDirty = false
		}
	}
	return kvstage.Ready(struct{}{})
}

// lowestPos returns the lowest position of the events of t, a tenant of s
// with events.
func (d *streamDecider) lowestPos(s *runStream, t *runTenant) kvstage.Step[uint64] {
	pos := uint64(math.MaxUint64)
	if _, queue := queueOf(d.set, s.id); queue && t.stats.VisibleCount > 0 {
		low, ab, ok := d.con.lowestQueuedPos(s.id, t.tenant).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		pos = low
	} else if t.stats.VisibleCount > 0 {
		fkv, ab, ok := d.kv.First(t.bySeq()).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		kv, found := fkv.Get()
		if !found {
			return kvstage.Fault[uint64](fmt.Errorf("stream %d has a tenant with %d visible events and no event by sequence number", s.id, t.stats.VisibleCount))
		}
		v, err := streamkey.DecodeStreamBySeqValue(kv.Value)
		if err != nil {
			return kvstage.Fault[uint64](fmt.Errorf("stream %d: %w", s.id, err))
		}
		pos = v.Pos
	}
	if t.stats.ScheduledCount > 0 {
		fkv, ab, ok := d.kv.First(t.schedBySeq()).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		kv, found := fkv.Get()
		if !found {
			return kvstage.Fault[uint64](fmt.Errorf("stream %d has a tenant with %d scheduled events and no event by sequence number", s.id, t.stats.ScheduledCount))
		}
		id, err := streamkey.DecodeStreamEventIDValue(kv.Value)
		if err != nil {
			return kvstage.Fault[uint64](fmt.Errorf("stream %d: %w", s.id, err))
		}
		sev, ab, ok := d.scheduledEvent(s, t, id).Unwrap()
		if !ok {
			return ab.Into[uint64]()
		}
		ev, found := sev.Get()
		if !found {
			return kvstage.Fault[uint64](fmt.Errorf("stream %d has a scheduled event by sequence number with no key by event ID", s.id))
		}
		pos = min(pos, ev.Pos)
	}
	return kvstage.Ready(pos)
}
