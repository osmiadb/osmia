package commitrequest

import (
	"math"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The largest parts of an event, in bytes: its ordering key and
// the name of a scheduled event. The Query Processor refuses an event with a
// larger part, and the bounds of the writes below take the largest event.
const (
	MaxOrderingKeyBytes = 255
	MaxEventNameBytes   = 255
)

// A transaction counts in its writes what the entry of its commit writes for
// each of its CANCELs, settlements, REDRIVEs, deletions from a DLQ,
// insertions in a DLQ, and SEEKs: the key and the value of each put, the
// two keys of each range that it deletes, the key of each delete, the
// record of each event that it appends to the Stream layer, and, for the
// positions that the Stream layer deletes, StreamDeleteBytes. The Adjudicator decides what such an operation
// writes on the state of the commit, which the transaction does not know, so
// the transaction counts the most that the operation can write: each key
// that a path of the decision can write, with the largest event and the
// longest reason. The tests of the Adjudicator check that no entry writes
// more.

// StreamDeleteBytes is what the deletion of a range of positions of a Stream
// counts: the ID of the Stream, and the start and the end of the range.
const StreamDeleteBytes = 3 * 8

// largestEvent is the record of an event with the largest parts, as the
// state of a Consumer keeps it, and longestReason the longest reason of a
// NAK or a TERM.
var (
	largestEvent  = keyspace.ConsumerEvent{HasOrderingKey: true, OrderingKey: strings.Repeat("k", MaxOrderingKeyBytes)}
	longestReason = strings.Repeat("r", MaxReasonBytes)
)

// The sizes of the values that the operations write: the largest record of
// an event in process and in the DLQ, and the fixed values.
var (
	maxInflightBytes = len(keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{
		Event: largestEvent, State: keyspace.StateDelivering, HasLastError: true, LastError: longestReason,
	}))
	maxDeadLetterBytes = len(keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{
		Event: largestEvent, Reason: keyspace.DeadLetterTerm, HasLastError: true, LastError: longestReason,
	}))
	maxPendingBytes    = len(keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: largestEvent, FromRedrive: true, HasLastError: true, LastError: longestReason}))
	maxVisibleBytes    = len(keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: largestEvent}))
	unsettledBytes     = len(keyspace.EncodeConsumerUnsettled(keyspace.ConsumerUnsettled{}))
	eventIDBytes       = len(keyspace.EncodeStreamEventIDValue([16]byte{}))
	consumerMetaBytes  = len(keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{}))
	consumerStatsBytes = len(keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{}))
	consumerTimeBytes  = len(keyspace.EncodeConsumerTimeValue(0))
	consumerHeldBytes  = len(keyspace.EncodeConsumerHeldCount(0))
	streamStatsBytes   = len(keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{}))
	streamShardBytes   = len(keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{}))
)

// writeBound sums the sizes of the writes of an operation, and keeps the
// first failure to build a key.
type writeBound struct {
	n   int
	err error
}

// add adds key, which the operation deletes, or puts with a value that the
// caller adds.
func (b *writeBound) add(key []byte, err error) {
	if err != nil && b.err == nil {
		b.err = err
	}
	b.n += len(key)
}

// tenantPart returns the tenant of an operation, the tenant ID id of the
// tenant type typeID, with no tenant when has is false, and the bytes of the
// tenant in a key, which some values hold. It fails when a key cannot hold
// the tenant.
func tenantPart(has bool, typeID uint64, id string) (keyspace.Tenant, int, error) {
	tenant := keyspace.NoTenant()
	if has {
		tenant = keyspace.ForTenant(typeID, id)
	}
	part, err := keyspace.EncodeStreamTenantPart(tenant)
	return tenant, len(part), err
}

// unsettledBound adds to b the keys of an event of the tenant of the
// Consumer c among the events that are not settled, which an operation
// puts with their values when put is true, or deletes: by sequence number,
// and by the largest ordering key.
func unsettledBound(b *writeBound, c uint64, tenant keyspace.Tenant, put bool) {
	b.add(keyspace.ConsumerUnsettledKey(c, tenant, keyspace.BandInStream, 0))
	b.add(keyspace.ConsumerUnsettledByOrdKey(c, tenant, keyspace.BandInStream, largestEvent.OrderingKey, 0))
	if put {
		b.n += unsettledBytes + eventIDBytes
	}
}

// queueBound adds to b what an operation writes in the Stream of a Queue
// when an event leaves the Queue or comes back to it: the counts of the
// tenant and of the shard, the key of the tenant among the lowest positions,
// which moves, and the position.
func queueBound(b *writeBound, st uint64, tenant keyspace.Tenant, part int) {
	b.add(keyspace.StreamTenantStatsKey(st, tenant))
	b.n += streamStatsBytes
	b.add(keyspace.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	lowest := keyspace.StreamShardMinPosKey(st, 0, keyspace.StreamOwnerTenant)
	b.add(lowest, nil)
	b.add(lowest, nil)
	b.n += part + StreamDeleteBytes
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the settlement s, as a transaction counts its writes. It fails when a key
// cannot hold the tenant of s.
//
// An ACK deletes the record of the event in process, its key by state, the
// ordering key that it holds, and its keys among the events that are not
// settled, and writes the counts of the Consumer, of the tenant and of the
// shard. The ACK of an event out of the Stream also releases its position:
// it writes the count of the position, moves the key of the lowest held
// position, and deletes the position, and the ACK of an event that came
// back from the DLQ while the Stream has it deletes the key of its
// position. The ACK of an event of a Queue takes it out of the counts of
// the Queue, moves the key of the lowest position of the tenant, and
// deletes the position. A TERM deletes the same keys as an ACK, and puts
// the event in the DLQ: its record, its keys by event ID and by ordering
// key, the key of the oldest event of the DLQ of the tenant, the count of
// the position that the DLQ holds, and the key of the lowest held position.
// A NAK or a DEFER writes the record with a new state and a new time, which
// moves its key by state and the key of the tenant among the earliest
// waiting events, or, at max_deliver or max_defer, moves the event to the
// DLQ as a TERM does. An EXTEND writes the record with a new deadline. A
// record keeps the reason of an earlier NAK, DEFER, or TERM when s gives
// none, so each record counts the longest reason.
//
// A move to the DLQ can also delete the oldest events of the DLQ, to keep
// it within dead_letter_max_size_per_tenant and dead_letter_max_size.
// MaxWrites does not count those deletions: the limits of the DLQ decide
// them, as DROP_OLDEST and max_age decide the deletions of events for an
// EMIT, and one move to the DLQ makes at most 1000 of them.
func (s ConsumerSettle) MaxWrites() (int, error) {
	tenant, part, err := tenantPart(s.HasTenant, s.TenantTypeID, s.Tenant)
	if err != nil {
		return 0, err
	}
	c, st := s.Consumer, uint64(s.Stream)
	inflight, err := keyspace.ConsumerInflightKey(c, tenant, s.EventID)
	if err != nil {
		return 0, err
	}
	state, err := keyspace.ConsumerStateDueKey(c, tenant, keyspace.BandInStream, keyspace.StateDelivering, 0, 0)
	if err != nil {
		return 0, err
	}
	wait, err := keyspace.ConsumerWaitDueKey(c, 0, tenant)
	if err != nil {
		return 0, err
	}
	// rewrite writes the record with a new state or deadline: it deletes
	// the key by state, puts the record and the new key by state, and moves
	// the key of the tenant among the earliest waiting events.
	rewrite := len(inflight) + maxInflightBytes + 2*len(state) + unsettledBytes + 2*len(wait)
	if s.Action == SettleExtend {
		return rewrite, nil
	}
	var end writeBound
	end.add(inflight, nil)
	end.add(state, nil)
	end.add(keyspace.ConsumerOrderingKey(c, tenant, keyspace.BandInStream, largestEvent.OrderingKey))
	unsettledBound(&end, c, tenant, false)
	end.add(keyspace.ConsumerRedrivePosKey(c, tenant, 0))
	end.add(keyspace.ConsumerTenantStatsKey(c, tenant))
	end.n += consumerStatsBytes
	end.add(keyspace.ConsumerShardMetaKey(c), nil)
	end.n += consumerMetaBytes
	held := keyspace.StreamShardMinPosKey(st, 0, keyspace.StreamOwnerConsumer(c))
	end.add(keyspace.ConsumerHeldPosKey(c, tenant, keyspace.HeldByOutOfStream, 0))
	end.n += consumerHeldBytes
	end.add(held, nil)
	end.add(held, nil)
	end.n += part
	if s.Action == SettleAck {
		end.n += StreamDeleteBytes
	} else {
		end.add(keyspace.ConsumerDLQKey(c, tenant, 0, s.EventID))
		end.n += maxDeadLetterBytes
		end.add(keyspace.ConsumerDLQByIDKey(c, tenant, s.EventID))
		end.n += consumerTimeBytes
		end.add(keyspace.ConsumerDLQByOrdKey(c, tenant, largestEvent.OrderingKey, 0, s.EventID))
		end.add(keyspace.ConsumerDLQAgeKey(c, 0, tenant))
		end.add(keyspace.ConsumerHeldPosKey(c, tenant, keyspace.HeldByDLQ, 0))
		end.n += consumerHeldBytes
	}
	queueBound(&end, st, tenant, part)
	if end.err != nil {
		return 0, end.err
	}
	if s.Action == SettleNak || s.Action == SettleDefer {
		return max(end.n, rewrite), nil
	}
	return end.n, nil
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the cancel c, as a transaction counts its writes. It fails when a key
// cannot hold the tenant of c. The CANCEL deletes the keys of the scheduled
// event: by event ID, by name, by visible_at, by sequence number, and by
// emitted_at. It moves the keys of the tenant among the next scheduled
// events and the lowest positions of the Stream, writes the counts of the
// tenant and of the shard, and deletes the position of the event.
func (c StreamCancel) MaxWrites() (int, error) {
	tenant, part, err := tenantPart(c.HasTenant, c.TenantTypeID, c.Tenant)
	if err != nil {
		return 0, err
	}
	st := uint64(c.Stream)
	var b writeBound
	b.add(keyspace.StreamSchedByIDKey(st, tenant, c.EventID))
	b.add(keyspace.StreamSchedByNameKey(st, tenant, strings.Repeat("n", MaxEventNameBytes)))
	b.add(keyspace.StreamSchedByTimeKey(st, tenant, 0, 0))
	b.add(keyspace.StreamSchedBySeqKey(st, tenant, 0))
	b.add(keyspace.StreamSchedByEmittedAtKey(st, tenant, 0, 0))
	b.add(keyspace.StreamTenantStatsKey(st, tenant))
	b.n += streamStatsBytes
	b.add(keyspace.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	next := keyspace.StreamShardSchedKey(st, 0, 0)
	b.add(next, nil)
	b.add(next, nil)
	b.n += part
	lowest := keyspace.StreamShardMinPosKey(st, 0, keyspace.StreamOwnerTenant)
	b.add(lowest, nil)
	b.add(lowest, nil)
	b.n += part
	b.n += StreamDeleteBytes
	return b.n, b.err
}

// dlqBound returns the bound of what the entry of a request writes for the
// removal of the events items from the DLQ of the Consumer c, of the tenant
// with the ID id of the tenant type typeID, or with no tenant when has is
// false, for the caller to add to: for each event, the deletion of its key,
// of its keys by event ID and by ordering key, and of the key of the oldest
// event of the DLQ of the tenant, which the next event replaces, the count
// of the position that the DLQ holds, and the key of the event among the
// events that the last SEEK does not give; and once, the key of the oldest
// event that remains, the counts of the tenant, and the state of the
// Consumer on the shard. It returns the tenant too, and part, the size of
// the tenant in a key.
func dlqBound(c uint64, has bool, typeID uint64, id string, items []DeadLetter) (b writeBound, tenant keyspace.Tenant, part int) {
	tenant, part, err := tenantPart(has, typeID, id)
	if err != nil {
		return writeBound{err: err}, tenant, 0
	}
	for _, it := range items {
		b.add(keyspace.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID))
		b.add(keyspace.ConsumerDLQByIDKey(c, tenant, it.EventID))
		b.add(keyspace.ConsumerDLQByOrdKey(c, tenant, largestEvent.OrderingKey, it.DeadLetteredAt, it.EventID))
		b.add(keyspace.ConsumerDLQAgeKey(c, it.DeadLetteredAt, tenant))
		b.add(keyspace.ConsumerHeldPosKey(c, tenant, keyspace.HeldByDLQ, 0))
		b.n += consumerHeldBytes
		b.add(keyspace.ConsumerSeekSkipKey(c, tenant, 0, 0))
	}
	b.add(keyspace.ConsumerDLQAgeKey(c, 0, tenant))
	b.add(keyspace.ConsumerTenantStatsKey(c, tenant))
	b.n += consumerStatsBytes
	b.add(keyspace.ConsumerShardMetaKey(c), nil)
	b.n += consumerMetaBytes
	return b, tenant, part
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the REDRIVE r, as a transaction counts its writes. It fails when a key
// cannot hold the tenant of r. Each event leaves the DLQ, as dlqBound
// counts, and waits for a delivery: the entry puts its key and its record,
// which counts the largest event and the longest reason, and its keys among
// the events that are not settled. An event that the Stream still has gets
// the key of its position, and an event that it no longer has holds its
// position in the band out of the Stream: the entry puts the count of the
// position for it. Each event can delete the key of the lowest held
// position of the tenant, which the next position replaces once at the end,
// with the tenant as its value. An event of a Queue counts in the Queue
// again, which moves the key of the lowest position of the tenant once.
func (r ConsumerRedrive) MaxWrites() (int, error) {
	b, tenant, part := dlqBound(r.Consumer, r.HasTenant, r.TenantTypeID, r.Tenant, r.Items)
	for _, it := range r.Items {
		b.add(keyspace.ConsumerPendingKey(r.Consumer, tenant, keyspace.BandInStream, keyspace.ConsumerQueuePos{}, it.EventID))
		b.n += maxPendingBytes
		unsettledBound(&b, r.Consumer, tenant, true)
		b.add(keyspace.ConsumerHeldPosKey(r.Consumer, tenant, keyspace.HeldByOutOfStream, 0))
		b.n += consumerHeldBytes
	}
	held := keyspace.StreamShardMinPosKey(uint64(r.Stream), 0, keyspace.StreamOwnerConsumer(r.Consumer))
	for range r.Items {
		b.add(held, nil)
	}
	b.add(held, nil)
	b.n += part
	queueBound(&b, uint64(r.Stream), tenant, part)
	return b.n, b.err
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the deletion d of events from a DLQ, as a transaction counts its writes.
// It fails when a key cannot hold the tenant of d. Each event leaves the
// DLQ, as dlqBound counts, and the DLQ holds its position no longer: the
// entry deletes the key of the lowest held position of the tenant, which
// the next position replaces once at the end, with the tenant as its value.
// The Stream layer deletes the position when nothing else holds it, and the
// positions of the events count as one range each.
func (d ConsumerDeleteDLQ) MaxWrites() (int, error) {
	b, _, part := dlqBound(d.Consumer, d.HasTenant, d.TenantTypeID, d.Tenant, d.Items)
	held := keyspace.StreamShardMinPosKey(uint64(d.Stream), 0, keyspace.StreamOwnerConsumer(d.Consumer))
	for range d.Items {
		b.add(held, nil)
		b.n += StreamDeleteBytes
	}
	b.add(held, nil)
	b.n += part
	return b.n, b.err
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the SEEK s, as a transaction counts its writes. It fails when a key cannot
// hold the tenant of s. The SEEK deletes the range of the keys of the
// tenant that it replaces, writes the counts of the tenant and the state of
// the Consumer on the shard, moves the key of the tenant among the earliest
// waiting events to the band out of the Stream, and puts or deletes the key
// that says that its events go on in later entries. It gives at most
// MaxSeekEvents events, each with its key and its record, which counts the
// largest event, and its keys among the events that are not settled: a
// SEEK gives an event that is in the Stream, with no reason of an earlier
// NAK, DEFER, or TERM.
func (s ConsumerSeek) MaxWrites() (int, error) {
	tenant, _, err := tenantPart(s.HasTenant, s.TenantTypeID, s.Tenant)
	if err != nil {
		return 0, err
	}
	span, err := keyspace.ConsumerTransientSpan(s.Consumer, tenant)
	if err != nil {
		return 0, err
	}
	b := writeBound{n: len(span.Start) + len(span.End)}
	b.add(keyspace.ConsumerTenantStatsKey(s.Consumer, tenant))
	b.n += consumerStatsBytes
	b.add(keyspace.ConsumerShardMetaKey(s.Consumer), nil)
	b.n += consumerMetaBytes
	wait, err := keyspace.ConsumerWaitDueKey(s.Consumer, 0, tenant)
	b.add(wait, err)
	b.add(wait, nil)
	b.add(keyspace.ConsumerSeekKey(s.Consumer, tenant))
	var event writeBound
	event.add(keyspace.ConsumerPendingKey(s.Consumer, tenant, keyspace.BandInStream, keyspace.ConsumerQueuePos{}, [16]byte{}))
	event.n += maxVisibleBytes
	unsettledBound(&event, s.Consumer, tenant, true)
	if event.err != nil {
		return 0, event.err
	}
	b.n += MaxSeekEvents() * event.n
	return b.n, b.err
}

// MaxWrites returns the most bytes that the entry of a request writes for
// the insertion o of an event in a DLQ, as a transaction counts its writes.
// It fails when a key cannot hold the tenant of the event, or the event
// cannot be encoded. The entry appends the record of the event to the
// Stream layer, with the largest sequence number and times, and writes the
// counts of the Stream on the shard. The event enters the DLQ as a TERM puts
// one there: its record with the reason and the last error of o, its keys
// by event ID and by ordering key, the key of the oldest event of the DLQ
// of the tenant, the count of the position that the DLQ holds, and the key
// of the lowest held position, which moves; and the counts of the tenant and
// the state of the Consumer on the shard. As for a TERM, MaxWrites does not
// count the oldest events that the limits of the DLQ delete.
func (o ConsumerInsertDLQ) MaxWrites() (int, error) {
	ev := o.Event
	tenant, part, err := tenantPart(ev.HasTenant, ev.TenantTypeID, ev.Tenant)
	if err != nil {
		return 0, err
	}
	ev.Seq, ev.EmittedAt, ev.VisibleAt = math.MaxUint64, math.MaxInt64, math.MaxInt64
	record, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		return 0, err
	}
	c, st := o.Consumer, uint64(o.Stream)
	b := writeBound{n: len(record)}
	b.add(keyspace.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	b.add(keyspace.ConsumerDLQKey(c, tenant, 0, ev.EventID))
	b.n += len(keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{
		Event:        keyspace.ConsumerEvent{StreamEventRef: keyspace.StreamEventRef{Pos: math.MaxUint64, Size: math.MaxUint32}, Seq: math.MaxUint64, EmittedAt: math.MaxInt64, VisibleAt: math.MaxInt64, HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey},
		Reason:       o.Reason,
		HasLastError: o.HasLastError, LastError: o.LastError,
		DeliverCount: o.DeliverCount, DeferCount: o.DeferCount, RedriveCount: o.RedriveCount,
	}))
	b.add(keyspace.ConsumerDLQByIDKey(c, tenant, ev.EventID))
	b.n += consumerTimeBytes
	if ev.HasOrderingKey {
		b.add(keyspace.ConsumerDLQByOrdKey(c, tenant, ev.OrderingKey, 0, ev.EventID))
	}
	b.add(keyspace.ConsumerDLQAgeKey(c, 0, tenant))
	b.add(keyspace.ConsumerHeldPosKey(c, tenant, keyspace.HeldByDLQ, 0))
	b.n += consumerHeldBytes
	held := keyspace.StreamShardMinPosKey(st, 0, keyspace.StreamOwnerConsumer(c))
	b.add(held, nil)
	b.add(held, nil)
	b.n += part
	b.add(keyspace.ConsumerTenantStatsKey(c, tenant))
	b.n += consumerStatsBytes
	b.add(keyspace.ConsumerShardMetaKey(c), nil)
	b.n += consumerMetaBytes
	return b.n, b.err
}
