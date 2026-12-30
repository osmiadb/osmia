package commitrequest

import (
	"math"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// The largest parts of an event, in bytes: its ordering key and
// the name of a scheduled event. The Query Processor refuses an event with a
// larger part, and the bounds of the writes below take the largest event.
const (
	MaxOrderingKeyBytes = 255
	MaxEventNameBytes   = 255
	// MaxCompletedEvictPerSettle is the maximum number of oldest completed_event
	// records that one settlement deletes inline to stay within completed_max_bytes.
	MaxCompletedEvictPerSettle = 8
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

// largestOrderingKey is the largest ordering key of an event, for the keys
// by ordering key, and largestKey and longestReason are the sizes of the
// largest ordering key and of the longest reason of a NAK or a TERM, for the
// record of an event as the state of a Consumer keeps it.
var (
	largestOrderingKey = strings.Repeat("k", MaxOrderingKeyBytes)
	largestKey         = opt.Some(MaxOrderingKeyBytes)
	longestReason      = opt.Some(MaxReasonBytes)
)

// The sizes of the fixed values that the operations write.
const (
	unsettledBytes     = consumerkey.ConsumerUnsettledValueSize
	eventIDBytes       = streamkey.StreamEventIDValueSize
	consumerMetaBytes  = consumerkey.ConsumerShardMetaValueSize
	consumerStatsBytes = consumerkey.ConsumerTenantStatsValueSize
	consumerTimeBytes  = consumerkey.ConsumerTimeValueSize
	consumerHeldBytes  = consumerkey.ConsumerCountValueSize
	streamStatsBytes   = streamkey.StreamTenantStatsValueSize
	streamShardBytes   = streamkey.StreamShardStatsValueSize
)

// The sizes of the largest records of an event that the operations write:
// in process, in the DLQ, and waiting for a delivery after a REDRIVE and
// after a SEEK.
var (
	maxInflightBytes        = consumerkey.ConsumerInflightSize(largestKey, longestReason)
	maxDeadLetterBytes      = consumerkey.ConsumerDeadLetterSize(largestKey, longestReason)
	maxPendingBytes         = consumerkey.ConsumerPendingSize(largestKey, longestReason, false)
	maxVisibleBytes         = consumerkey.ConsumerPendingSize(largestKey, opt.None[int](), false)
	maxCompletedRecordBytes = consumerkey.CompletedRecordSize(longestReason)
)

// sizeOf returns the size of s, or none when s has no value.
func sizeOf(s opt.Val[string]) opt.Val[int] {
	if v, ok := s.Get(); ok {
		return opt.Some(len(v))
	}
	return opt.None[int]()
}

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

// tenantPart returns the bytes of the tenant of an operation in a key, which
// some values hold. It fails when a key cannot hold the tenant.
func tenantPart(tenant keyspace.Tenant) (int, error) {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	return len(part), err
}

// eventOrderingKey returns the ordering key of the event ev.
func eventOrderingKey(ev logentry.StreamEvent) opt.Val[string] {
	if !ev.HasOrderingKey {
		return opt.None[string]()
	}
	return opt.Some(ev.OrderingKey.Raw())
}

// eventTenant returns the tenant of the event ev.
func eventTenant(ev logentry.StreamEvent) keyspace.Tenant {
	if !ev.HasTenant {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(ids.TenantTypeID(ev.TenantTypeID), ev.Tenant)
}

// unsettledBound adds to b the keys of an event of the tenant of the
// Consumer c among the events that are not settled, which an operation
// puts with their values when put is true, or deletes: by sequence number,
// and by the largest ordering key.
func unsettledBound(b *writeBound, c ids.ObjectID, tenant keyspace.Tenant, put bool) {
	b.add(consumerkey.ConsumerUnsettledKey(c, tenant, consumerkey.BandInStream, 0))
	b.add(consumerkey.ConsumerUnsettledByOrdKey(c, tenant, consumerkey.BandInStream, largestOrderingKey, 0))
	if put {
		b.n += unsettledBytes + eventIDBytes
	}
}

// queueBound adds to b what an operation writes in the Stream of a Queue
// when an event leaves the Queue or comes back to it: the counts of the
// tenant and of the shard, the key of the tenant among the lowest positions,
// which moves, and the position.
func queueBound(b *writeBound, st ids.ObjectID, tenant keyspace.Tenant, part int) {
	b.add(streamkey.StreamTenantStatsKey(st, tenant))
	b.n += streamStatsBytes
	b.add(streamkey.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	lowest := streamkey.StreamShardMinPosKey(st, 0, streamkey.StreamOwnerTenant)
	b.add(lowest, nil)
	b.add(lowest, nil)
	b.n += part + StreamDeleteBytes
}

// completedBound adds to b the most bytes that recording one 0x26 terminal
// record (including overwriting a prior REDRIVE record) and evicting up to
// MaxCompletedEvictPerSettle oldest records for completed_max_bytes can write.
// Evicted records may belong to any tenant on the shard, so eviction key
// lengths use a maximum-length tenant ID of the same tenant type.
func completedBound(b *writeBound, c ids.ObjectID, tenant keyspace.Tenant) {
	evictTenant := tenant
	if tenant.HasTenant() {
		evictTenant = keyspace.ForTenant(tenant.TypeID(), strings.Repeat("t", 128))
	}
	b.add(consumerkey.CompletedRecordKey(c, tenant, [16]byte{}))
	b.n += maxCompletedRecordBytes
	b.add(consumerkey.CompletedByTimeKey(c, tenant, 0, [16]byte{}))
	b.add(consumerkey.CompletedByTimeKey(c, tenant, 0, [16]byte{}))
	b.add(consumerkey.CompletedCountsKey(c, tenant))
	b.n += consumerkey.CompletedCountsMaxSize
	b.add(consumerkey.CompletedShardCountsKey(c), nil)
	b.n += consumerkey.CompletedCountsMaxSize
	bucketAge, err := consumerkey.CompletedBucketAgeKey(c, 0, 0)
	b.add(bucketAge, err)
	b.add(bucketAge, nil)
	bucketByID, err := consumerkey.CompletedBucketByIDKey(c, 0)
	b.add(bucketByID, err)
	b.n += consumerkey.CompletedBucketTimeValueSize

	var evict writeBound
	evict.add(consumerkey.CompletedRecordKey(c, evictTenant, [16]byte{}))
	evict.add(consumerkey.CompletedByTimeKey(c, evictTenant, 0, [16]byte{}))
	evict.add(consumerkey.CompletedCountsKey(c, evictTenant))
	evict.n += consumerkey.CompletedCountsMaxSize
	evict.add(bucketAge, nil)
	evict.add(bucketAge, nil)
	evict.add(bucketByID, nil)
	evict.n += consumerkey.CompletedBucketTimeValueSize
	if evict.err != nil && b.err == nil {
		b.err = evict.err
	}
	b.n += MaxCompletedEvictPerSettle * evict.n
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
// DLQ as a TERM does. Each terminal outcome (ACK, TERM, MAX_DELIVER, and
// MAX_DEFER) may also write one completed_event record (replacing any older
// record from before a REDRIVE) and evict up to MaxCompletedEvictPerSettle
// oldest records inline. An EXTEND writes the record with a new deadline. A
// record keeps the reason of an earlier NAK, DEFER, or TERM when s gives
// none, so each record counts the longest reason.
//
// A move to the DLQ can also delete the oldest events of the DLQ, to keep
// it within dead_letter_max_bytes_per_tenant and dead_letter_max_bytes.
// MaxWrites does not count those deletions: the limits of the DLQ decide
// them, as DROP_OLDEST and max_age decide the deletions of events for an
// EMIT, and one move to the DLQ makes at most 1000 of them.
func (s ConsumerSettle) MaxWrites() (int, error) {
	tenant := s.Tenant
	part, err := tenantPart(tenant)
	if err != nil {
		return 0, err
	}
	c, st := s.Consumer, s.Stream
	inflight, err := consumerkey.ConsumerInflightKey(c, tenant, s.EventID)
	if err != nil {
		return 0, err
	}
	state, err := consumerkey.ConsumerStateDueKey(c, tenant, consumerkey.BandInStream, consumerkey.StateDelivering, 0, 0)
	if err != nil {
		return 0, err
	}
	wait, err := consumerkey.ConsumerWaitDueKey(c, 0, tenant)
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
	end.add(consumerkey.ConsumerOrderingKey(c, tenant, consumerkey.BandInStream, largestOrderingKey))
	unsettledBound(&end, c, tenant, false)
	end.add(consumerkey.ConsumerRedrivePosKey(c, tenant, 0))
	end.add(consumerkey.ConsumerTenantStatsKey(c, tenant))
	end.n += consumerStatsBytes
	end.add(consumerkey.ConsumerShardMetaKey(c), nil)
	end.n += consumerMetaBytes
	held := streamkey.StreamShardMinPosKey(st, 0, streamkey.StreamOwnerConsumer(c))
	end.add(consumerkey.ConsumerHeldPosKey(c, tenant, consumerkey.HeldByOutOfStream, 0))
	end.n += consumerHeldBytes
	end.add(held, nil)
	end.add(held, nil)
	end.n += part
	if s.Action == SettleAck {
		end.n += StreamDeleteBytes
	} else {
		end.add(consumerkey.ConsumerDLQKey(c, tenant, 0, s.EventID))
		end.n += maxDeadLetterBytes
		end.add(consumerkey.ConsumerDLQByIDKey(c, tenant, s.EventID))
		end.n += consumerTimeBytes
		end.add(consumerkey.ConsumerDLQByOrdKey(c, tenant, largestOrderingKey, 0, s.EventID))
		end.add(consumerkey.ConsumerDLQAgeKey(c, 0, tenant))
		end.add(consumerkey.ConsumerHeldPosKey(c, tenant, consumerkey.HeldByDLQ, 0))
		end.n += consumerHeldBytes
	}
	completedBound(&end, c, tenant)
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
	tenant := c.Tenant
	part, err := tenantPart(tenant)
	if err != nil {
		return 0, err
	}
	st := c.Stream
	var b writeBound
	b.add(streamkey.StreamSchedByIDKey(st, tenant, c.EventID))
	b.add(streamkey.StreamSchedByNameKey(st, tenant, strings.Repeat("n", MaxEventNameBytes)))
	b.add(streamkey.StreamSchedByTimeKey(st, tenant, 0, 0))
	b.add(streamkey.StreamSchedBySeqKey(st, tenant, 0))
	b.add(streamkey.StreamSchedByEmittedAtKey(st, tenant, 0, 0))
	b.add(streamkey.StreamTenantStatsKey(st, tenant))
	b.n += streamStatsBytes
	b.add(streamkey.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	next := streamkey.StreamShardSchedKey(st, 0, 0)
	b.add(next, nil)
	b.add(next, nil)
	b.n += part
	lowest := streamkey.StreamShardMinPosKey(st, 0, streamkey.StreamOwnerTenant)
	b.add(lowest, nil)
	b.add(lowest, nil)
	b.n += part
	b.n += StreamDeleteBytes
	return b.n, b.err
}

// dlqBound returns the bound of what the entry of a request writes for the
// removal of the events items from the DLQ of the Consumer c, of the tenant
// tenant, for the caller to add to: for each event, the deletion of its key,
// of its keys by event ID and by ordering key, and of the key of the oldest
// event of the DLQ of the tenant, which the next event replaces, the count
// of the position that the DLQ holds, and the key of the event among the
// events that the last SEEK does not give; and once, the key of the oldest
// event that remains, the counts of the tenant, and the state of the
// Consumer on the shard. It returns part, the size of the tenant in a key,
// too.
func dlqBound(c ids.ObjectID, tenant keyspace.Tenant, items []DeadLetter) (b writeBound, part int) {
	part, err := tenantPart(tenant)
	if err != nil {
		return writeBound{err: err}, 0
	}
	for _, it := range items {
		b.add(consumerkey.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID))
		b.add(consumerkey.ConsumerDLQByIDKey(c, tenant, it.EventID))
		b.add(consumerkey.ConsumerDLQByOrdKey(c, tenant, largestOrderingKey, it.DeadLetteredAt, it.EventID))
		b.add(consumerkey.ConsumerDLQAgeKey(c, it.DeadLetteredAt, tenant))
		b.add(consumerkey.ConsumerHeldPosKey(c, tenant, consumerkey.HeldByDLQ, 0))
		b.n += consumerHeldBytes
		b.add(consumerkey.ConsumerSeekSkipKey(c, tenant, 0, 0, 0))
	}
	b.add(consumerkey.ConsumerDLQAgeKey(c, 0, tenant))
	b.add(consumerkey.ConsumerTenantStatsKey(c, tenant))
	b.n += consumerStatsBytes
	b.add(consumerkey.ConsumerShardMetaKey(c), nil)
	b.n += consumerMetaBytes
	return b, part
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
	tenant := r.Tenant
	b, part := dlqBound(r.Consumer, tenant, r.Items)
	for _, it := range r.Items {
		b.add(consumerkey.ConsumerPendingKey(r.Consumer, tenant, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{}, it.EventID))
		b.n += maxPendingBytes
		unsettledBound(&b, r.Consumer, tenant, true)
		b.add(consumerkey.ConsumerHeldPosKey(r.Consumer, tenant, consumerkey.HeldByOutOfStream, 0))
		b.n += consumerHeldBytes
	}
	held := streamkey.StreamShardMinPosKey(r.Stream, 0, streamkey.StreamOwnerConsumer(r.Consumer))
	for range r.Items {
		b.add(held, nil)
	}
	b.add(held, nil)
	b.n += part
	queueBound(&b, r.Stream, tenant, part)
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
	b, part := dlqBound(d.Consumer, d.Tenant, d.Items)
	held := streamkey.StreamShardMinPosKey(d.Stream, 0, streamkey.StreamOwnerConsumer(d.Consumer))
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
	tenant := s.Tenant
	_, err := tenantPart(tenant)
	if err != nil {
		return 0, err
	}
	span, err := consumerkey.ConsumerTransientSpan(s.Consumer, tenant)
	if err != nil {
		return 0, err
	}
	b := writeBound{n: len(span.Start) + len(span.End)}
	b.add(consumerkey.ConsumerTenantStatsKey(s.Consumer, tenant))
	b.n += consumerStatsBytes
	b.add(consumerkey.ConsumerShardMetaKey(s.Consumer), nil)
	b.n += consumerMetaBytes
	wait, err := consumerkey.ConsumerWaitDueKey(s.Consumer, 0, tenant)
	b.add(wait, err)
	b.add(wait, nil)
	b.add(consumerkey.ConsumerSeekKey(s.Consumer, tenant))
	var event writeBound
	event.add(consumerkey.ConsumerPendingKey(s.Consumer, tenant, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{}, [16]byte{}))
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
	tenant := eventTenant(ev)
	part, err := tenantPart(tenant)
	if err != nil {
		return 0, err
	}
	ev.Seq, ev.EmittedAt, ev.VisibleAt = math.MaxUint64, math.MaxInt64, math.MaxInt64
	record, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		return 0, err
	}
	c, st := o.Consumer, o.Stream
	b := writeBound{n: len(record)}
	b.add(streamkey.StreamShardStatsKey(st), nil)
	b.n += streamShardBytes
	b.add(consumerkey.ConsumerDLQKey(c, tenant, 0, ev.EventID))
	b.n += consumerkey.ConsumerDeadLetterSize(sizeOf(eventOrderingKey(ev)), sizeOf(o.LastError))
	b.add(consumerkey.ConsumerDLQByIDKey(c, tenant, ev.EventID))
	b.n += consumerTimeBytes
	if key, ok := eventOrderingKey(ev).Get(); ok {
		b.add(consumerkey.ConsumerDLQByOrdKey(c, tenant, key, 0, ev.EventID))
	}
	b.add(consumerkey.ConsumerDLQAgeKey(c, 0, tenant))
	b.add(consumerkey.ConsumerHeldPosKey(c, tenant, consumerkey.HeldByDLQ, 0))
	b.n += consumerHeldBytes
	held := streamkey.StreamShardMinPosKey(st, 0, streamkey.StreamOwnerConsumer(c))
	b.add(held, nil)
	b.add(held, nil)
	b.n += part
	b.add(consumerkey.ConsumerTenantStatsKey(c, tenant))
	b.n += consumerStatsBytes
	b.add(consumerkey.ConsumerShardMetaKey(c), nil)
	b.n += consumerMetaBytes
	return b.n, b.err
}
