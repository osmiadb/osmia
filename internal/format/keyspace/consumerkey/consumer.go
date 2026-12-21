package consumerkey

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The keys of the kind consumer_state hold the state of one Consumer, or of
// one Queue, on one shard. After its prefix, the consumer ID and the tenant
// part, a key has one byte that says what it is.
//
// Four of them hold the state of the whole shard, and have the prefix of no
// tenant:
//
//   - 0x00, the state of the Consumer on the shard: prefix || 0x00. The
//     value is a ConsumerShardMeta.
//   - 0x17, the oldest event in the DLQ of each tenant with events in the
//     DLQ: prefix || 0x17 || oldest_dlq_at || tenant part. The value is
//     empty.
//   - 0x18, the tenants whose last SEEK still gives them events in later
//     entries: prefix || 0x18 || tenant part. The value is empty.
//   - 0x19, the earliest time at which an event of each tenant that waits
//     for a redelivery or is deferred is due: prefix || 0x19 || due_at ||
//     tenant part. The value is empty.
//
// The keys 0x17 to 0x19 are the only keys under the prefix of no tenant
// that name another tenant, so the removal of the state of a tenant removes
// such keys with the range of the tenant. They come after every key of the
// tenants (ConsumerShardTailSpan).
//
// The others hold the state of the Consumer for one tenant, or for the
// events with no tenant. The key 0x01 holds the counts of the tenant: prefix
// || 0x01, with a ConsumerTenantStats. The events that are not settled are in
// one of two bands (ConsumerBand), each with the same six kinds of keys at
// the same offsets from the first mark of the band:
//
//   - +0, the events that wait for a delivery, in the order of their
//     delivery: prefix || mark || queued_at || enqueue_seq || event_id. The
//     value is a ConsumerPending. ConsumerQueuePos says what the place of an
//     event in this order is.
//   - +1, the events in process (in delivery, waiting for a redelivery, or
//     deferred): prefix || mark || event_id. The value is a
//     ConsumerInflight.
//   - +2, the events in process by their state and the time of their next
//     change: prefix || mark || state || due_at || seq. The value is a
//     ConsumerUnsettled.
//   - +3, the ordering keys that events in process hold: prefix || mark ||
//     ordering_key. The value is the event ID.
//   - +4, the events that are not settled by sequence number: prefix ||
//     mark || seq. The value is a ConsumerUnsettled.
//   - +5, the events that are not settled and have an ordering key, by
//     ordering key and then by sequence number: prefix || mark ||
//     ordering_key || seq. The value is the event ID.
//
// The band in the Stream (BandInStream) starts at 0x02, and has two more
// kinds of keys:
//
//   - 0x08, the positions of the events that came back from the DLQ while
//     the Stream still has them: prefix || 0x08 || pos. The value is empty.
//   - 0x09, the events that left the DLQ while the last SEEK still gives
//     events in later entries, which it does not give: prefix || 0x09 ||
//     visible_at || seq. The value is empty.
//
// The keys 0x02 to 0x09 are the state that a SEEK replaces
// (ConsumerTransientSpan). The DLQ has the keys 0x0A to 0x0D, which a SEEK
// keeps:
//
//   - 0x0A, the events in the DLQ, in the order of the time at which they
//     moved there: prefix || 0x0A || dead_lettered_at || event_id. The value
//     is a ConsumerDeadLetter.
//   - 0x0B, the events in the DLQ by event ID: prefix || 0x0B || event_id.
//     The value is the time at which the event moved to the DLQ.
//   - 0x0C, the events in the DLQ with an ordering key, by ordering key:
//     prefix || 0x0C || ordering_key || dead_lettered_at || event_id. The
//     value is empty.
//   - 0x0D, the positions of the Stream layer that the events in the DLQ
//     hold: prefix || 0x0D || pos. The value is the number of such events at
//     the position, more than 0.
//
// The band out of the Stream (BandOutOfStream) starts at 0x10, and a SEEK
// keeps it too. It has one more kind of key:
//
//   - 0x16, the positions of the Stream layer that its events hold: prefix
//     || 0x16 || pos. The value is the number of such events at the
//     position, more than 0.
//
// The keys have the encodings of the keys of the kind stream_event: a
// sequence number, an enqueue_seq, and a position are 8 bytes, and an event
// ID 16 bytes, in big endian order, a time in microseconds since the Unix
// epoch is 8 bytes in the encoding that keeps the order of the values, a
// state is 1 byte, and an ordering key has the encoding of a string. The
// values have the encodings of the values of the kind stream_event.

// The bytes after the prefix of a key of the kind consumer_state.
const (
	consumerShardMetaMark   byte = 0x00
	consumerTenantStatsMark byte = 0x01
	consumerInStreamMark    byte = 0x02
	consumerRedrivePosMark  byte = 0x08
	consumerSeekSkipMark    byte = 0x09
	consumerDLQMark         byte = 0x0A
	consumerDLQByIDMark     byte = 0x0B
	consumerDLQByOrdMark    byte = 0x0C
	consumerDLQPosMark      byte = 0x0D
	consumerOutOfStreamMark byte = 0x10
	consumerOutOfStreamPos  byte = 0x16
	consumerDLQAgeMark      byte = 0x17
	consumerSeekMark        byte = 0x18
	consumerWaitDueMark     byte = 0x19
)

// The offsets of the kinds of the keys of a band from its first mark.
const (
	bandPending  byte = 0
	bandActive   byte = 1
	bandStateDue byte = 2
	bandOrdLock  byte = 3
	bandBySeq    byte = 4
	bandByOrd    byte = 5
)

// The sizes of the fixed values of the keys of the kind consumer_state.
const (
	ConsumerShardMetaValueSize   = 8 + 1 + 10*8
	ConsumerTenantStatsValueSize = 10*8 + 2*consumerBandCountsSize + 6*8 + 2
	consumerBandCountsSize       = 5*8 + 8
	ConsumerTimeValueSize        = 8
	ConsumerCountValueSize       = 8
	ConsumerUnsettledValueSize   = 16 + 8 + 8 + 8
)

// ConsumerBand is a band of the events of a Consumer for a tenant that are
// not settled. BandInStream holds the events whose bytes the Stream keeps:
// the events that became visible, and the events that came back from the DLQ
// while the Stream still had them. BandOutOfStream holds the events that came
// back from the DLQ after the Stream no longer had them, or that the DLQ took
// with no delivery: they hold their positions themselves, and a SEEK keeps
// them. A Queue has only BandInStream.
type ConsumerBand uint8

// The bands.
const (
	BandInStream ConsumerBand = iota
	BandOutOfStream
)

// first returns the first mark of b.
func (b ConsumerBand) first() byte {
	if b == BandOutOfStream {
		return consumerOutOfStreamMark
	}
	return consumerInStreamMark
}

// bandOf returns the band whose kind of key at offset has the mark mark, or
// false when no band has it.
func bandOf(mark, offset byte) (ConsumerBand, bool) {
	switch mark {
	case consumerInStreamMark + offset:
		return BandInStream, true
	case consumerOutOfStreamMark + offset:
		return BandOutOfStream, true
	}
	return 0, false
}

// consumerKey returns the prefix of the keys of the Consumer and the tenant,
// with mark after it.
func consumerKey(consumerID ids.ObjectID, tenant keyspace.Tenant, mark byte) ([]byte, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

// consumerShardKey returns the prefix of the keys of the Consumer with the
// prefix of no tenant, with mark after it.
func consumerShardKey(consumerID ids.ObjectID, mark byte) []byte {
	key := keyenc.AppendID(keys.ConsumerState.Tag(), consumerID)
	return append(key, keyenc.NoTenantMarker[0], keyenc.NoTenantMarker[1], mark)
}

// consumerSpan returns the range of the keys of the Consumer and the tenant
// with mark after their prefix.
func consumerSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, mark byte) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, mark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// cutConsumerKey reads the consumer ID and the tenant of a key of the kind
// consumer_state, and checks that mark follows them. rest is the bytes after
// mark.
func cutConsumerKey(key []byte, mark byte, what string) (consumerID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	consumerID, tenant, rest, err = DecodeConsumerStatePrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a consumer_state key: the key is not a key %s", what)
	}
	return consumerID, tenant, rest[1:], nil
}

// cutConsumerKeySize is cutConsumerKey for a key with size bytes after mark.
func cutConsumerKeySize(key []byte, mark byte, size int, what string) (consumerID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	consumerID, tenant, rest, err = cutConsumerKey(key, mark, what)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	if len(rest) != size {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after its mark, want %d", what, len(rest), size)
	}
	return consumerID, tenant, rest, nil
}

// cutBandKey reads the consumer ID, the tenant, and the band of a key of the
// kind of the offset in a band, and checks that size bytes follow the mark.
func cutBandKey(key []byte, offset byte, size int, what string) (consumerID ids.ObjectID, tenant keyspace.Tenant, band ConsumerBand, rest []byte, err error) {
	consumerID, tenant, rest, err = DecodeConsumerStatePrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, nil, err
	}
	ok := len(rest) > 0
	if ok {
		band, ok = bandOf(rest[0], offset)
	}
	if !ok {
		return 0, keyspace.Tenant{}, 0, nil, fmt.Errorf("decode a consumer_state key: the key is not a key %s", what)
	}
	rest = rest[1:]
	if size >= 0 && len(rest) != size {
		return 0, keyspace.Tenant{}, 0, nil, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after its mark, want %d", what, len(rest), size)
	}
	return consumerID, tenant, band, rest, nil
}

// cutShardKey checks that a key that cutConsumerKey read has the prefix of
// no tenant, as the keys of the state of the shard have.
func cutShardKey(tenant keyspace.Tenant, err error, what string) error {
	if err == nil && tenant.HasTenant() {
		return fmt.Errorf("decode a consumer_state key %s: the key has the prefix of a tenant", what)
	}
	return err
}

// ConsumerTenantKeys gives the keys and the ranges of the state of a
// Consumer for one tenant. It encodes the prefix of the tenant once, so a
// caller that needs several of them does not encode the tenant for each.
type ConsumerTenantKeys struct {
	prefix []byte
}

// NewConsumerTenantKeys returns the ConsumerTenantKeys of the Consumer and
// the tenant. It fails when the tenant ID has the byte that ends a tenant ID
// in a key.
func NewConsumerTenantKeys(consumerID ids.ObjectID, tenant keyspace.Tenant) (ConsumerTenantKeys, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return ConsumerTenantKeys{}, err
	}
	return ConsumerTenantKeys{prefix: prefix}, nil
}

func (k ConsumerTenantKeys) key(mark byte) []byte { return keyenc.MarkKey(k.prefix, mark) }
func (k ConsumerTenantKeys) span(mark byte) keyspace.Span {
	return keyenc.MarkSpan(k.prefix, mark, mark+1)
}

// StatsKey returns the key of the counts of the tenant
// (ConsumerTenantStatsKey).
func (k ConsumerTenantKeys) StatsKey() []byte { return k.key(consumerTenantStatsMark) }

// StateSpan returns the range of the keys of the state of the tenant
// (ConsumerTenantStateSpan).
func (k ConsumerTenantKeys) StateSpan() keyspace.Span {
	return keyenc.MarkSpan(k.prefix, consumerTenantStatsMark, ConsumerTenantEndMark)
}

// PendingSpan, ActiveSpan, StateDueSpan, and BySeqSpan return the ranges of
// the keys of the band b of the events that wait for a delivery, of the
// events in process, of the events in process by state, and of the events
// that are not settled by sequence number.
func (k ConsumerTenantKeys) PendingSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandPending)
}
func (k ConsumerTenantKeys) ActiveSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandActive)
}
func (k ConsumerTenantKeys) StateDueSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandStateDue)
}
func (k ConsumerTenantKeys) BySeqSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandBySeq)
}

// DLQSpan returns the range of the keys of the events in the DLQ
// (ConsumerDLQSpan).
func (k ConsumerTenantKeys) DLQSpan() keyspace.Span { return k.span(consumerDLQMark) }

// HeldPosSpan returns the range of the keys of the positions that h holds
// (ConsumerHeldPosSpan).
func (k ConsumerTenantKeys) HeldPosSpan(h ConsumerHolder) (keyspace.Span, error) {
	mark, err := h.mark()
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.span(mark), nil
}

// ConsumerTenantStateSpan returns the range of the keys of the state of the
// Consumer for the tenant: all the keys of the tenant, without the keys of
// the state of the shard that the prefix of no tenant also has.
func ConsumerTenantStateSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.StateSpan(), nil
}

// ConsumerTenantEndMark is the byte after the prefix of a tenant at the end
// of ConsumerTenantStateSpan: the keys of the state of a tenant have a lower
// byte there, and the keys of the state of the shard after them have it or
// a higher one.
const ConsumerTenantEndMark = consumerDLQAgeMark

// ConsumerTransientSpan returns the range of the keys of the state of the
// Consumer for the tenant that a SEEK replaces: the band in the Stream. The
// DLQ and the band out of the Stream are not in it.
func ConsumerTransientSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.MarkSpan(prefix, consumerInStreamMark, consumerDLQMark), nil
}

// ConsumerShardTailSpan returns the range of the keys of the state of the
// shard that come after the keys of every tenant of the Consumer: the keys
// of the oldest events of the DLQs of the tenants, and of the tenants whose
// SEEK gives events in later entries.
func ConsumerShardTailSpan(consumerID ids.ObjectID) keyspace.Span {
	start := consumerShardKey(consumerID, consumerDLQAgeMark)
	return keyspace.Span{Start: start, End: keyenc.PrefixSpan(start[:len(start)-1]).End}
}

// ConsumerShardMetaKey returns the key of the state of the Consumer on the
// shard.
func ConsumerShardMetaKey(consumerID ids.ObjectID) []byte {
	return consumerShardKey(consumerID, consumerShardMetaMark)
}

// DecodeConsumerShardMetaKey reads a key that ConsumerShardMetaKey made.
func DecodeConsumerShardMetaKey(key []byte) (consumerID ids.ObjectID, err error) {
	const what = "of the state of a Consumer on the shard"
	consumerID, tenant, _, err := cutConsumerKeySize(key, consumerShardMetaMark, 0, what)
	if err := cutShardKey(tenant, err, what); err != nil {
		return 0, err
	}
	return consumerID, nil
}

// ConsumerDLQAgeKey returns the key of the oldest event in the DLQ of the
// Consumer for the tenant, which moved there at deadLetteredAt, in
// microseconds since the Unix epoch. It fails when the tenant ID has the
// byte that ends a tenant ID in a key.
func ConsumerDLQAgeKey(consumerID ids.ObjectID, deadLetteredAt ids.EpochMicros, tenant keyspace.Tenant) ([]byte, error) {
	key := keyenc.AppendInt64Of(consumerShardKey(consumerID, consumerDLQAgeMark), deadLetteredAt)
	key, err := keyenc.AppendTenant(key, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.ConsumerState.Name(), err)
	}
	return key, nil
}

// DecodeConsumerDLQAgeKey reads a key that ConsumerDLQAgeKey made.
func DecodeConsumerDLQAgeKey(key []byte) (consumerID ids.ObjectID, deadLetteredAt ids.EpochMicros, tenant keyspace.Tenant, err error) {
	const what = "of the oldest event in the DLQ of a tenant"
	consumerID, prefixTenant, rest, err := cutConsumerKey(key, consumerDLQAgeMark, what)
	if err := cutShardKey(prefixTenant, err, what); err != nil {
		return 0, 0, keyspace.Tenant{}, err
	}
	deadLetteredAt, rest, err = keyenc.DecodeEpochMicros(rest)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	tenant, rest, err = keyenc.DecodeTenant(rest)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the tenant", what, len(rest))
	}
	return consumerID, deadLetteredAt, tenant, nil
}

// ConsumerDLQAgeSpan returns the range of the keys of the oldest events in
// the DLQ of the tenants of the Consumer.
func ConsumerDLQAgeSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerDLQAgeMark))
}

// ConsumerSeekKey returns the key that says that the last SEEK of the
// Consumer for the tenant gives events in later entries. It fails when the
// tenant ID has the byte that ends a tenant ID in a key.
func ConsumerSeekKey(consumerID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {
	key, err := keyenc.AppendTenant(consumerShardKey(consumerID, consumerSeekMark), tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.ConsumerState.Name(), err)
	}
	return key, nil
}

// DecodeConsumerSeekKey reads a key that ConsumerSeekKey made.
func DecodeConsumerSeekKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, err error) {
	const what = "of a tenant whose SEEK goes on"
	consumerID, prefixTenant, rest, err := cutConsumerKey(key, consumerSeekMark, what)
	if err := cutShardKey(prefixTenant, err, what); err != nil {
		return 0, keyspace.Tenant{}, err
	}
	tenant, rest, err = keyenc.DecodeTenant(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the tenant", what, len(rest))
	}
	return consumerID, tenant, nil
}

// ConsumerSeekSpan returns the range of the keys of the tenants of the
// Consumer whose SEEK gives events in later entries.
func ConsumerSeekSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerSeekMark))
}

// ConsumerWaitDueKey returns the key of the earliest time dueAt, in
// microseconds since the Unix epoch, at which an event of the tenant that
// waits for a redelivery or is deferred is due. It fails when the tenant ID
// has the byte that ends a tenant ID in a key.
func ConsumerWaitDueKey(consumerID ids.ObjectID, dueAt ids.EpochMicros, tenant keyspace.Tenant) ([]byte, error) {
	key := keyenc.AppendInt64Of(consumerShardKey(consumerID, consumerWaitDueMark), dueAt)
	key, err := keyenc.AppendTenant(key, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.ConsumerState.Name(), err)
	}
	return key, nil
}

// DecodeConsumerWaitDueKey reads a key that ConsumerWaitDueKey made.
func DecodeConsumerWaitDueKey(key []byte) (consumerID ids.ObjectID, dueAt ids.EpochMicros, tenant keyspace.Tenant, err error) {
	const what = "of the earliest waiting event of a tenant"
	consumerID, prefixTenant, rest, err := cutConsumerKey(key, consumerWaitDueMark, what)
	if err := cutShardKey(prefixTenant, err, what); err != nil {
		return 0, 0, keyspace.Tenant{}, err
	}
	dueAt, rest, err = keyenc.DecodeEpochMicros(rest)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	tenant, rest, err = keyenc.DecodeTenant(rest)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the tenant", what, len(rest))
	}
	return consumerID, dueAt, tenant, nil
}

// ConsumerWaitDueSpan returns the range of the keys of the earliest waiting
// events of the tenants of the Consumer.
func ConsumerWaitDueSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerWaitDueMark))
}

// ConsumerTenantStatsKey returns the key of the counts of the Consumer for
// the tenant. It fails when the tenant ID has the byte that ends a tenant ID
// in a key, as each key of the state of a tenant does.
func ConsumerTenantStatsKey(consumerID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return nil, err
	}
	return k.StatsKey(), nil
}

// DecodeConsumerTenantStatsKey reads a key that ConsumerTenantStatsKey made.
func DecodeConsumerTenantStatsKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, err error) {
	consumerID, tenant, _, err = cutConsumerKeySize(key, consumerTenantStatsMark, 0, "of the counts of a tenant")
	return consumerID, tenant, err
}

// ConsumerQueuePos is the place of an event in the order of the delivery of
// the events of a tenant: by QueuedAt, then by EnqueueSeq, and then by the
// event ID. The place of an event does not change while it is not settled:
// a NAK, the end of its ack_wait, and a DEFER keep it.
type ConsumerQueuePos struct {
	// QueuedAt is the effective visible time of the event, in microseconds
	// since the Unix epoch: its visible_at, or the commit time of the
	// REDRIVE that moved it back from the DLQ.
	QueuedAt ids.EpochMicros
	// EnqueueSeq orders the events with one QueuedAt: the sequence number of
	// an event that became visible, and for a REDRIVE, a number after the
	// place of each event that waited before it
	// (ConsumerTenantStats.NextEnqueueSeq).
	EnqueueSeq EnqueueSeq
}

// VisibleQueuePos returns the place of the event ev that became visible.
func VisibleQueuePos(ev ConsumerEvent) ConsumerQueuePos {
	return ConsumerQueuePos{QueuedAt: ev.VisibleAt, EnqueueSeq: EnqueueSeq(ev.Seq)}
}

// Compare returns -1, 0, or +1 when p is before, at, or after q.
func (p ConsumerQueuePos) Compare(q ConsumerQueuePos) int {
	switch {
	case p.QueuedAt != q.QueuedAt:
		if p.QueuedAt < q.QueuedAt {
			return -1
		}
		return 1
	case p.EnqueueSeq != q.EnqueueSeq:
		if p.EnqueueSeq < q.EnqueueSeq {
			return -1
		}
		return 1
	}
	return 0
}

// ConsumerPendingKey returns the key of the event eventID of the tenant that
// waits for a delivery by the Consumer in the band b, at the place pos.
func ConsumerPendingKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, pos ConsumerQueuePos, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandPending)
	if err != nil {
		return nil, err
	}
	return append(appendQueuePos(key, pos), eventID[:]...), nil
}

// appendQueuePos appends the place pos as the keys have it.
func appendQueuePos(key []byte, pos ConsumerQueuePos) []byte {
	return binary.BigEndian.AppendUint64(keyenc.AppendInt64Of(key, pos.QueuedAt), uint64(pos.EnqueueSeq))
}

// appendPlace appends the place pos as the values have it.
func appendPlace(v []byte, pos ConsumerQueuePos) []byte {
	return binary.BigEndian.AppendUint64(keyenc.AppendTime(v, pos.QueuedAt), uint64(pos.EnqueueSeq))
}

// decodePlace reads the 16 bytes that appendPlace appended.
func decodePlace(v []byte) ConsumerQueuePos {
	return ConsumerQueuePos{QueuedAt: keyenc.DecodeTime(v), EnqueueSeq: EnqueueSeq(binary.BigEndian.Uint64(v[8:]))}
}

// DecodeConsumerPendingKey reads a key that ConsumerPendingKey made.
func DecodeConsumerPendingKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, pos ConsumerQueuePos, eventID [16]byte, err error) {
	consumerID, tenant, b, rest, err := cutBandKey(key, bandPending, 8+8+16, "of an event that waits for a delivery")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, ConsumerQueuePos{}, eventID, err
	}
	pos.QueuedAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	pos.EnqueueSeq = EnqueueSeq(binary.BigEndian.Uint64(rest))
	return consumerID, tenant, b, pos, [16]byte(rest[8:]), nil
}

// ConsumerPendingSpan returns the range of the keys of the events of the
// tenant that wait for a delivery by the Consumer in the band b.
func ConsumerPendingSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandPending)
}

// ConsumerInflightKey returns the key of the event eventID of the tenant in
// process in the band in the Stream. ConsumerActiveKey gives the key in
// either band.
func ConsumerInflightKey(consumerID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	return ConsumerActiveKey(consumerID, tenant, BandInStream, eventID)
}

// ConsumerActiveKey returns the key of the event eventID of the tenant in
// process in the band b: in delivery, waiting for a redelivery, or
// deferred.
func ConsumerActiveKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandActive)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeConsumerInflightKey reads a key that ConsumerActiveKey made.
func DecodeConsumerInflightKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, eventID [16]byte, err error) {
	consumerID, tenant, b, rest, err := cutBandKey(key, bandActive, 16, "of an event in process")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, eventID, err
	}
	return consumerID, tenant, b, [16]byte(rest), nil
}

// ConsumerInflightSpan returns the range of the keys of the events of the
// tenant in process in the band b.
func ConsumerInflightSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandActive)
}

// ConsumerDeliveryState is the state of an event in process.
type ConsumerDeliveryState byte

// The states of an event in process.
const (
	// StateDelivering is an event in delivery, which waits for its
	// settlement until its ack_wait passes.
	StateDelivering ConsumerDeliveryState = iota + 1
	// StateRetryWaiting is an event that waits for a redelivery after a NAK
	// or the end of its ack_wait.
	StateRetryWaiting
	// StateDeferred is an event that a DEFER made wait for its next
	// delivery.
	StateDeferred
)

// valid reports whether s is one of the states.
func (s ConsumerDeliveryState) valid() bool { return s >= StateDelivering && s <= StateDeferred }

// ConsumerStateDueKey returns the key of the event of the tenant in process
// in the band b with the state state, the time of its next change dueAt, in
// microseconds since the Unix epoch, and the sequence number seq.
func ConsumerStateDueKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, state ConsumerDeliveryState, dueAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandStateDue)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(append(key, byte(state)), dueAt, seq), nil
}

// DecodeConsumerStateDueKey reads a key that ConsumerStateDueKey made.
func DecodeConsumerStateDueKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, state ConsumerDeliveryState, dueAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	consumerID, tenant, b, rest, err := cutBandKey(key, bandStateDue, 1+8+8, "of an event in process by state")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, 0, 0, err
	}
	state = ConsumerDeliveryState(rest[0])
	if !state.valid() {
		return 0, keyspace.Tenant{}, 0, 0, 0, 0, fmt.Errorf("decode a consumer_state key of an event in process by state: the state %d has no meaning", state)
	}
	dueAt, seq, _ = keyenc.DecodeTimeSeq(rest[1:], "of the events in process by state")
	return consumerID, tenant, b, state, dueAt, seq, nil
}

// ConsumerStateDueSpan returns the range of the keys of the events of the
// tenant in process in the band b by state.
func ConsumerStateDueSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandStateDue)
}

// ConsumerStateDueStateSpan returns the range of the keys of the events of the
// tenant in process in the band b in the state state, by the time of their
// next change.
func ConsumerStateDueStateSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, state ConsumerDeliveryState) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandStateDue)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(append(key, byte(state))), nil
}

// ConsumerOrderingKey returns the key of the ordering key orderingKey of the
// tenant, which an event in process in the band b holds.
func ConsumerOrderingKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandOrdLock)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendString(key, orderingKey), nil
}

// DecodeConsumerOrderingKey reads a key that ConsumerOrderingKey made.
func DecodeConsumerOrderingKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string, err error) {
	const what = "of an ordering key in process"
	consumerID, tenant, b, rest, err := cutBandKey(key, bandOrdLock, -1, what)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, "", err
	}
	orderingKey, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, "", fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, 0, "", fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the ordering key", what, len(rest))
	}
	return consumerID, tenant, b, orderingKey, nil
}

// ConsumerOrderingSpan returns the range of the keys of the ordering keys of
// the tenant that events in process in the band b hold.
func ConsumerOrderingSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandOrdLock)
}

// ConsumerUnsettledKey returns the key of the event of the tenant with the
// sequence number seq that is not settled in the band b.
func ConsumerUnsettledKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, seq ids.StreamSeq) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandBySeq)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(seq)), nil
}

// DecodeConsumerUnsettledKey reads a key that ConsumerUnsettledKey made.
func DecodeConsumerUnsettledKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, seq ids.StreamSeq, err error) {
	consumerID, tenant, b, rest, err := cutBandKey(key, bandBySeq, 8, "of an event that is not settled")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	return consumerID, tenant, b, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// ConsumerUnsettledSpan returns the range of the keys of the events of the
// tenant that are not settled in the band b, by sequence number.
func ConsumerUnsettledSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandBySeq)
}

// ConsumerUnsettledByOrdKey returns the key of the event of the tenant with
// the ordering key orderingKey and the sequence number seq that is not
// settled in the band b.
func ConsumerUnsettledByOrdKey(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string, seq ids.StreamSeq) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandByOrd)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(keyenc.AppendString(key, orderingKey), uint64(seq)), nil
}

// DecodeConsumerUnsettledByOrdKey reads a key that ConsumerUnsettledByOrdKey
// made.
func DecodeConsumerUnsettledByOrdKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string, seq ids.StreamSeq, err error) {
	const what = "of an event that is not settled by ordering key"
	consumerID, tenant, b, rest, err := cutBandKey(key, bandByOrd, -1, what)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, "", 0, err
	}
	orderingKey, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, "", 0, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 8 {
		return 0, keyspace.Tenant{}, 0, "", 0, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the ordering key, want 8", what, len(rest))
	}
	return consumerID, tenant, b, orderingKey, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// ConsumerUnsettledByOrdSpan returns the range of the keys of the events of
// the tenant with the ordering key orderingKey that are not settled in the
// band b.
func ConsumerUnsettledByOrdSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandByOrd)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(keyenc.AppendString(key, orderingKey)), nil
}

// ConsumerDLQKey returns the key of the event eventID of the tenant in the
// DLQ of the Consumer, which moved there at deadLetteredAt, in microseconds
// since the Unix epoch.
func ConsumerDLQKey(consumerID ids.ObjectID, tenant keyspace.Tenant, deadLetteredAt ids.EpochMicros, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQMark)
	if err != nil {
		return nil, err
	}
	return append(keyenc.AppendInt64Of(key, deadLetteredAt), eventID[:]...), nil
}

// DecodeConsumerDLQKey reads a key that ConsumerDLQKey made.
func DecodeConsumerDLQKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, deadLetteredAt ids.EpochMicros, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerDLQMark, 8+16, "of an event in the DLQ")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, eventID, err
	}
	deadLetteredAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	return consumerID, tenant, deadLetteredAt, [16]byte(rest), nil
}

// ConsumerDLQSpan returns the range of the keys of the events of the tenant
// in the DLQ of the Consumer.
func ConsumerDLQSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerDLQMark)
}

// ConsumerDLQByIDKey returns the key of the event eventID of the tenant in
// the DLQ of the Consumer, by its event ID.
func ConsumerDLQByIDKey(consumerID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQByIDMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeConsumerDLQByIDKey reads a key that ConsumerDLQByIDKey made.
func DecodeConsumerDLQByIDKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerDLQByIDMark, 16, "of an event in the DLQ by event ID")
	if err != nil {
		return 0, keyspace.Tenant{}, eventID, err
	}
	return consumerID, tenant, [16]byte(rest), nil
}

// ConsumerDLQByIDSpan returns the range of the keys of the events of the
// tenant in the DLQ of the Consumer, by event ID.
func ConsumerDLQByIDSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerDLQByIDMark)
}

// ConsumerDLQByOrdKey returns the key of the event eventID of the tenant
// with the ordering key orderingKey in the DLQ of the Consumer, which moved
// there at deadLetteredAt, in microseconds since the Unix epoch.
func ConsumerDLQByOrdKey(consumerID ids.ObjectID, tenant keyspace.Tenant, orderingKey string, deadLetteredAt ids.EpochMicros, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQByOrdMark)
	if err != nil {
		return nil, err
	}
	return append(keyenc.AppendInt64Of(keyenc.AppendString(key, orderingKey), deadLetteredAt), eventID[:]...), nil
}

// DecodeConsumerDLQByOrdKey reads a key that ConsumerDLQByOrdKey made.
func DecodeConsumerDLQByOrdKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, orderingKey string, deadLetteredAt ids.EpochMicros, eventID [16]byte, err error) {
	const what = "of an event in the DLQ by ordering key"
	consumerID, tenant, rest, err := cutConsumerKey(key, consumerDLQByOrdMark, what)
	if err != nil {
		return 0, keyspace.Tenant{}, "", 0, eventID, err
	}
	orderingKey, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, "", 0, eventID, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 8+16 {
		return 0, keyspace.Tenant{}, "", 0, eventID, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the ordering key, want 24", what, len(rest))
	}
	deadLetteredAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	return consumerID, tenant, orderingKey, deadLetteredAt, [16]byte(rest), nil
}

// ConsumerDLQByOrdSpan returns the range of the keys of the events of the
// tenant with the ordering key orderingKey in the DLQ of the Consumer.
func ConsumerDLQByOrdSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, orderingKey string) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQByOrdMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(keyenc.AppendString(key, orderingKey)), nil
}

// ConsumerHolder is what holds a position of the Stream layer for a
// Consumer: an event in its DLQ, or an event in its band out of the Stream.
type ConsumerHolder byte

// The holders of positions.
const (
	HeldByDLQ ConsumerHolder = iota + 1
	HeldByOutOfStream
)

// mark returns the mark of the keys of the positions that h holds.
func (h ConsumerHolder) mark() (byte, error) {
	switch h {
	case HeldByDLQ:
		return consumerDLQPosMark, nil
	case HeldByOutOfStream:
		return consumerOutOfStreamPos, nil
	}
	return 0, fmt.Errorf("encode a key of the kind %s: the holder %d has no meaning", keys.ConsumerState.Name(), h)
}

// ConsumerHeldPosKey returns the key of the position pos of the Stream layer
// that events of the tenant that h names hold for the Consumer.
func ConsumerHeldPosKey(consumerID ids.ObjectID, tenant keyspace.Tenant, h ConsumerHolder, pos ids.StreamPos) ([]byte, error) {
	mark, err := h.mark()
	if err != nil {
		return nil, err
	}
	key, err := consumerKey(consumerID, tenant, mark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(pos)), nil
}

// DecodeConsumerHeldPosKey reads a key that ConsumerHeldPosKey made.
func DecodeConsumerHeldPosKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, h ConsumerHolder, pos ids.StreamPos, err error) {
	consumerID, tenant, rest, err := DecodeConsumerStatePrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	switch {
	case len(rest) > 0 && rest[0] == consumerDLQPosMark:
		h = HeldByDLQ
	case len(rest) > 0 && rest[0] == consumerOutOfStreamPos:
		h = HeldByOutOfStream
	default:
		return 0, keyspace.Tenant{}, 0, 0, fmt.Errorf("decode a consumer_state key: the key is not a key of a held position")
	}
	if len(rest) != 1+8 {
		return 0, keyspace.Tenant{}, 0, 0, fmt.Errorf("decode a consumer_state key of a held position: the key has %d bytes after its mark, want 8", len(rest)-1)
	}
	return consumerID, tenant, h, ids.StreamPos(binary.BigEndian.Uint64(rest[1:])), nil
}

// ConsumerHeldPosSpan returns the range of the keys of the positions that
// the events of the tenant that h names hold for the Consumer.
func ConsumerHeldPosSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, h ConsumerHolder) (keyspace.Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.HeldPosSpan(h)
}

// ConsumerRedrivePosKey returns the key that says that the event of the
// tenant at the position pos came back from the DLQ while the Stream still
// has it: its state is in the band in the Stream.
func ConsumerRedrivePosKey(consumerID ids.ObjectID, tenant keyspace.Tenant, pos ids.StreamPos) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerRedrivePosMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(pos)), nil
}

// DecodeConsumerRedrivePosKey reads a key that ConsumerRedrivePosKey made.
func DecodeConsumerRedrivePosKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, pos ids.StreamPos, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerRedrivePosMark, 8, "of an event that came back from the DLQ in the Stream")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, err
	}
	return consumerID, tenant, ids.StreamPos(binary.BigEndian.Uint64(rest)), nil
}

// ConsumerSeekSkipKey returns the key of the event of the tenant with the
// visible_at visibleAt, in microseconds since the Unix epoch, and the
// sequence number seq, which left the DLQ of the Consumer while its last
// SEEK gives events in later entries, so that the SEEK does not give it.
func ConsumerSeekSkipKey(consumerID ids.ObjectID, tenant keyspace.Tenant, visibleAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerSeekSkipMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(key, visibleAt, seq), nil
}

// DecodeConsumerSeekSkipKey reads a key that ConsumerSeekSkipKey made.
func DecodeConsumerSeekSkipKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerSeekSkipMark, 8+8, "of an event that a SEEK does not give")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	visibleAt, seq, _ = keyenc.DecodeTimeSeq(rest, "of the events that a SEEK does not give")
	return consumerID, tenant, visibleAt, seq, nil
}

// ConsumerSeekSkipSpan returns the range of the keys of the events of the
// tenant that the last SEEK of the Consumer does not give.
func ConsumerSeekSkipSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerSeekSkipMark)
}

// ConsumerShardMeta is the value of the key of the state of a Consumer on a
// shard.
type ConsumerShardMeta struct {
	// StartVisibleAt is the visible_at, in microseconds since the Unix
	// epoch, from which the Consumer takes the events, and LatestMode says
	// that it takes only the events that become visible after its creation.
	StartVisibleAt ids.EpochMicros
	LatestMode     bool
	// BackfillDone says that the Consumer took every event before its
	// creation that it takes.
	BackfillDone bool
	// ShardDeliveringCount is the number of the events of the shard in
	// delivery ('INFLIGHT'), which the cap of the shard bounds, and
	// ShardInProcessCount the number of the events of the shard in process:
	// in delivery, waiting for a redelivery, or deferred.
	ShardDeliveringCount uint64
	ShardInProcessCount  uint64
	// ShardDLQCount is the number of the events of the shard in the DLQ, and
	// ShardDLQBytes the sum of their sizes.
	ShardDLQCount uint64
	ShardDLQBytes uint64
	// ShardOutOfStreamBytes is the sum of the sizes of the events of the
	// shard in the band out of the Stream, and ShardInStreamRedrivenBytes
	// the sum of the sizes of the events of the shard that came back from
	// the DLQ while the Stream had them and are not settled. Both count in
	// the dead_letter_max_size of a Consumer with the DLQ (HeldBytes). A
	// Queue has no events of the first kind, and counts none of the second,
	// which count in its own size limits.
	ShardOutOfStreamBytes      uint64
	ShardInStreamRedrivenBytes uint64
	// ConvergedPerTenantBytes is a bound of the bytes that each tenant of
	// the shard holds in the DLQ (ConsumerTenantStats.HeldBytes), with
	// math.MaxUint64 when nothing bounds them: when it is at most the
	// dead_letter_max_size_per_tenant of the Consumer, no tenant holds more
	// than that limit.
	ConvergedPerTenantBytes uint64
	// DroppedUnconsumedCount is the number of the events that the limits of
	// the Stream removed before the Consumer finished them, and
	// DLQDroppedCount the number of the events that the limits of the DLQ
	// removed.
	DroppedUnconsumedCount uint64
	DLQDroppedCount        uint64
	// RedrivenCount is the number of the events that REDRIVE moved back
	// from the DLQ.
	RedrivenCount uint64
}

// HeldBytes returns the bytes that the DLQ of a Consumer with the state m
// on the shard holds, which its dead_letter_max_size bounds: the events in
// the DLQ, the events that came back from it while the Stream had them, and
// the events of the band out of the Stream. It is math.MaxUint64 when the
// sum does not fit.
func (m ConsumerShardMeta) HeldBytes() uint64 {
	return heldBytes(m.ShardDLQBytes, m.ShardInStreamRedrivenBytes, m.ShardOutOfStreamBytes)
}

// heldBytes returns the sum of the bytes of the three kinds of events that a
// DLQ holds, or math.MaxUint64 when it does not fit.
func heldBytes(dlq, redriven, out uint64) uint64 {
	n, c1 := bits.Add64(dlq, redriven, 0)
	n, c2 := bits.Add64(n, out, 0)
	if c1|c2 != 0 {
		return math.MaxUint64
	}
	return n
}

// Takes reports whether a Consumer of a Stream with the state m on the
// shard takes an event that becomes visible at visibleAt, when no SEEK
// decides it.
func (m ConsumerShardMeta) Takes(visibleAt ids.EpochMicros) bool {
	return m.LatestMode || visibleAt >= m.StartVisibleAt
}

// The bits of the flags of a ConsumerShardMeta.
const (
	consumerLatestModeFlag   byte = 1 << 0
	consumerBackfillDoneFlag byte = 1 << 1
)

// EncodeConsumerShardMeta returns the value of the key of the state of a
// Consumer on a shard.
func EncodeConsumerShardMeta(m ConsumerShardMeta) []byte {
	v := keyenc.AppendTime(make([]byte, 0, ConsumerShardMetaValueSize), m.StartVisibleAt)
	var flags byte
	if m.LatestMode {
		flags |= consumerLatestModeFlag
	}
	if m.BackfillDone {
		flags |= consumerBackfillDoneFlag
	}
	v = append(v, flags)
	for _, n := range []uint64{
		m.ShardDeliveringCount, m.ShardInProcessCount, m.ShardDLQCount, m.ShardDLQBytes, m.ShardOutOfStreamBytes,
		m.DroppedUnconsumedCount, m.DLQDroppedCount, m.RedrivenCount, m.ShardInStreamRedrivenBytes, m.ConvergedPerTenantBytes,
	} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	return v
}

// DecodeConsumerShardMeta reads a value that EncodeConsumerShardMeta made.
func DecodeConsumerShardMeta(value []byte) (ConsumerShardMeta, error) {
	if len(value) != ConsumerShardMetaValueSize {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the value has %d bytes, want %d", len(value), ConsumerShardMetaValueSize)
	}
	flags := value[8]
	if flags&^(consumerLatestModeFlag|consumerBackfillDoneFlag) != 0 {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the flags %#02x have bits with no meaning", flags)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[9+8*i:]) }
	m := ConsumerShardMeta{
		StartVisibleAt: keyenc.DecodeTime(value), LatestMode: flags&consumerLatestModeFlag != 0, BackfillDone: flags&consumerBackfillDoneFlag != 0,
		ShardDeliveringCount: n(0), ShardInProcessCount: n(1), ShardDLQCount: n(2), ShardDLQBytes: n(3), ShardOutOfStreamBytes: n(4),
		DroppedUnconsumedCount: n(5), DLQDroppedCount: n(6), RedrivenCount: n(7), ShardInStreamRedrivenBytes: n(8), ConvergedPerTenantBytes: n(9),
	}
	if m.ShardDeliveringCount > m.ShardInProcessCount {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: %d events in delivery, more than the %d events in process", m.ShardDeliveringCount, m.ShardInProcessCount)
	}
	return m, nil
}

// ConsumerBandCounts are the counts of the events of a tenant in one band.
type ConsumerBandCounts struct {
	// PendingCount is the number of the events that wait for a delivery
	// ('PENDING'), and DeliveringCount, RetryWaitingCount, and DeferredCount
	// the numbers of the events in process in each of their states
	// ('INFLIGHT', 'RETRY_WAITING', 'DEFERRED').
	PendingCount      uint64
	DeliveringCount   uint64
	RetryWaitingCount uint64
	DeferredCount     uint64
	// BlockedKeyCount is the number of the ordering keys that the events in
	// process hold.
	BlockedKeyCount uint64
	// OldestPendingAt is the QueuedAt of the first event that waits for a
	// delivery, in microseconds since the Unix epoch, or 0 when PendingCount
	// is 0.
	OldestPendingAt ids.EpochMicros
}

// InProcess returns the number of the events of c in process.
func (c ConsumerBandCounts) InProcess() uint64 {
	return c.DeliveringCount + c.RetryWaitingCount + c.DeferredCount
}

// Add counts n more events in the state state. A negative n counts fewer.
func (c *ConsumerBandCounts) Add(state ConsumerDeliveryState, n int) {
	switch state {
	case StateDelivering:
		c.DeliveringCount += uint64(n)
	case StateRetryWaiting:
		c.RetryWaitingCount += uint64(n)
	case StateDeferred:
		c.DeferredCount += uint64(n)
	}
}

// Of returns the number of the events of c in the state state.
func (c ConsumerBandCounts) Of(state ConsumerDeliveryState) uint64 {
	switch state {
	case StateDelivering:
		return c.DeliveringCount
	case StateRetryWaiting:
		return c.RetryWaitingCount
	case StateDeferred:
		return c.DeferredCount
	}
	return 0
}

func appendBandCounts(v []byte, c ConsumerBandCounts) []byte {
	for _, n := range []uint64{c.PendingCount, c.DeliveringCount, c.RetryWaitingCount, c.DeferredCount, c.BlockedKeyCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	return keyenc.AppendTime(v, c.OldestPendingAt)
}

func decodeBandCounts(v []byte) ConsumerBandCounts {
	n := func(i int) uint64 { return binary.BigEndian.Uint64(v[8*i:]) }
	return ConsumerBandCounts{
		PendingCount: n(0), DeliveringCount: n(1), RetryWaitingCount: n(2), DeferredCount: n(3), BlockedKeyCount: n(4),
		OldestPendingAt: keyenc.DecodeTime(v[40:]),
	}
}

// ConsumerTenantStats is the value of the key of the counts of a Consumer for
// a tenant.
type ConsumerTenantStats struct {
	// SeekEpoch is the number of the SEEKs of the tenant, which each receipt
	// names, so that a SEEK makes the receipts of the band in the Stream
	// before it invalid.
	SeekEpoch streamkey.SeekEpoch
	// InStream and OutOfStream are the counts of the events of each band.
	InStream    ConsumerBandCounts
	OutOfStream ConsumerBandCounts
	// OutOfStreamBytes is the sum of the sizes of the events in the band out
	// of the Stream, and InStreamRedrivenBytes the sum of the sizes of the
	// events of a Consumer that came back from the DLQ while the Stream had
	// them and are not settled.
	OutOfStreamBytes      uint64
	InStreamRedrivenBytes uint64
	// DLQCount is the number of the events in the DLQ, and DLQBytes the sum
	// of their sizes.
	DLQCount uint64
	DLQBytes uint64
	// OldestDLQAt is the time at which the oldest event in the DLQ moved
	// there, in microseconds since the Unix epoch, or 0 when DLQCount is 0.
	OldestDLQAt ids.EpochMicros
	// WaitDueAt is the earliest time at which an event that waits for a
	// redelivery or is deferred is due, in either band, in microseconds
	// since the Unix epoch, or 0 when none waits: the time of the key of
	// the tenant among the earliest waiting events (ConsumerWaitDueKey).
	WaitDueAt ids.EpochMicros
	// HeldCount is the number of the events that hold their positions in
	// the keys of the held positions: the events in the DLQ (HeldByDLQ), and
	// the events of the band out of the Stream (HeldByOutOfStream).
	// MinHeldPos is the lowest of those positions when HeldCount is more
	// than 0: the part of the key of the Consumer among the lowest positions
	// of the live events of the stream.
	HeldCount  uint64
	MinHeldPos ids.StreamPos
	// LastQueuedAt is the latest ConsumerQueuePos.QueuedAt that an event of
	// the tenant got, and NextEnqueueSeq the lowest EnqueueSeq after each
	// place with that QueuedAt: no event that waits for a delivery has a
	// later place than (LastQueuedAt, NextEnqueueSeq).
	LastQueuedAt   ids.EpochMicros
	NextEnqueueSeq EnqueueSeq
	// SeekFloor says which of the events that become visible the last SEEK
	// of the tenant takes: the events whose visible_at is SeekFloorAt or
	// after it, or whose sequence number is SeekFloorSeq or more. With
	// SeekFloorNone, it takes every event.
	SeekFloor    ConsumerSeekFloor
	SeekFloorAt  ids.EpochMicros
	SeekFloorSeq ids.StreamSeq
	// SeekBackfill is the cursor of the backfill of the last SEEK, when the
	// SEEK gives the tenant the visible events of the Stream in later
	// entries.
	SeekBackfill opt.Val[ConsumerSeekBackfill]
}

// ConsumerSeekBackfill is the cursor of the backfill of a SEEK: the SEEK
// gives the events after (At, Seq) in the order of visible_at and then of
// seq, up to the events whose visible_at is Until.
type ConsumerSeekBackfill struct {
	At    ids.EpochMicros
	Seq   ids.StreamSeq
	Until ids.EpochMicros
}

// HeldBytes returns the bytes that the DLQ of the tenant with the counts s
// holds, which its dead_letter_max_size_per_tenant bounds, as
// ConsumerShardMeta.HeldBytes counts them on the shard.
func (s ConsumerTenantStats) HeldBytes() uint64 {
	return heldBytes(s.DLQBytes, s.InStreamRedrivenBytes, s.OutOfStreamBytes)
}

// Band returns the counts of the band b of s.
func (s *ConsumerTenantStats) Band(b ConsumerBand) *ConsumerBandCounts {
	if b == BandOutOfStream {
		return &s.OutOfStream
	}
	return &s.InStream
}

// PendingCount returns the number of the events of s that wait for a
// delivery, in both bands.
func (s ConsumerTenantStats) PendingCount() uint64 {
	return s.InStream.PendingCount + s.OutOfStream.PendingCount
}

// InProcess returns the number of the events of s in process, in both
// bands: the count that max_inflight_per_tenant and max_inflight bound.
func (s ConsumerTenantStats) InProcess() uint64 {
	return s.InStream.InProcess() + s.OutOfStream.InProcess()
}

// Waiting returns the number of the events of s that wait for a redelivery
// or are deferred, in both bands.
func (s ConsumerTenantStats) Waiting() uint64 {
	return s.Of(StateRetryWaiting) + s.Of(StateDeferred)
}

// Of returns the number of the events of s in the state state, in both
// bands.
func (s ConsumerTenantStats) Of(state ConsumerDeliveryState) uint64 {
	return s.InStream.Of(state) + s.OutOfStream.Of(state)
}

// BlockedKeyCount returns the number of the ordering keys that the events of
// s in process hold, in both bands.
func (s ConsumerTenantStats) BlockedKeyCount() uint64 {
	return s.InStream.BlockedKeyCount + s.OutOfStream.BlockedKeyCount
}

// OldestPendingAt returns the earliest QueuedAt of the events of s that wait
// for a delivery, or 0 when none waits.
func (s ConsumerTenantStats) OldestPendingAt() ids.EpochMicros {
	switch {
	case s.InStream.PendingCount == 0:
		return s.OutOfStream.OldestPendingAt
	case s.OutOfStream.PendingCount == 0:
		return s.InStream.OldestPendingAt
	}
	return min(s.InStream.OldestPendingAt, s.OutOfStream.OldestPendingAt)
}

// SeekAhead reports whether the last SEEK of a tenant with the counts s
// gives in a later entry the visible event with the visible_at at and the
// sequence number seq: an event after the cursor of its backfill, and with
// a visible_at at or before the commit time of the SEEK.
func (s ConsumerTenantStats) SeekAhead(at ids.EpochMicros, seq ids.StreamSeq) bool {
	b, ok := s.SeekBackfill.Get()
	if !ok || at > b.Until {
		return false
	}
	return at > b.At || (at == b.At && seq > b.Seq)
}

// SeekTakes reports whether the last SEEK of a tenant with the counts s
// takes the event with the visible_at at and the sequence number seq: an
// event at the place of the SEEK or after it.
func (s ConsumerTenantStats) SeekTakes(at ids.EpochMicros, seq ids.StreamSeq) bool {
	switch s.SeekFloor {
	case SeekFloorTime:
		return at >= s.SeekFloorAt
	case SeekFloorSeq:
		return seq >= s.SeekFloorSeq
	case SeekFloorNone:
	}
	return true
}

// TakesVisible reports whether a Consumer of a Stream with the state m on
// the shard takes for a tenant with the counts s the event with the
// visible_at at and the sequence number seq that becomes visible: from the
// place of the last SEEK of the tenant when it had one, and else from the
// start of the Consumer. An event that the SEEK gives in a later entry
// waits for that entry instead.
func (s ConsumerTenantStats) TakesVisible(m ConsumerShardMeta, at ids.EpochMicros, seq ids.StreamSeq) bool {
	if s.SeekEpoch == 0 {
		return m.Takes(at)
	}
	return s.SeekTakes(at, seq) && !s.SeekAhead(at, seq)
}

// ConsumerSeekFloor is the kind of the bound below which the last SEEK of a
// tenant takes no event.
type ConsumerSeekFloor byte

// The kinds of the bounds of a SEEK.
const (
	SeekFloorNone ConsumerSeekFloor = iota
	SeekFloorTime
	SeekFloorSeq
)

// consumerSeekBackfillFlag is the bit of the flags of a ConsumerTenantStats
// that says that its SEEK gives events in later entries.
const consumerSeekBackfillFlag byte = 1 << 0

// EncodeConsumerTenantStats returns the value of the key of the counts of a
// Consumer for a tenant.
func EncodeConsumerTenantStats(s ConsumerTenantStats) []byte {
	v := make([]byte, 0, ConsumerTenantStatsValueSize)
	backfill, hasBackfill := s.SeekBackfill.Get()
	for _, n := range []uint64{uint64(s.SeekEpoch), s.OutOfStreamBytes, s.DLQCount, s.DLQBytes, s.HeldCount, uint64(s.MinHeldPos), uint64(s.NextEnqueueSeq), uint64(s.SeekFloorSeq), uint64(backfill.Seq), s.InStreamRedrivenBytes} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	v = appendBandCounts(appendBandCounts(v, s.InStream), s.OutOfStream)
	for _, at := range []ids.EpochMicros{s.OldestDLQAt, s.LastQueuedAt, s.SeekFloorAt, backfill.At, backfill.Until, s.WaitDueAt} {
		v = keyenc.AppendTime(v, at)
	}
	var flags byte
	if hasBackfill {
		flags |= consumerSeekBackfillFlag
	}
	return append(v, byte(s.SeekFloor), flags)
}

// DecodeConsumerTenantStats reads a value that EncodeConsumerTenantStats
// made.
func DecodeConsumerTenantStats(value []byte) (ConsumerTenantStats, error) {
	if len(value) != ConsumerTenantStatsValueSize {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the value has %d bytes, want %d", len(value), ConsumerTenantStatsValueSize)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[8*i:]) }
	bands := value[10*8:]
	times := bands[2*consumerBandCountsSize:]
	at := func(i int) ids.EpochMicros { return keyenc.DecodeTime(times[8*i:]) }
	floor, flags := ConsumerSeekFloor(times[48]), times[49]
	if floor > SeekFloorSeq {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the bound of the SEEK %d has no meaning", floor)
	}
	if flags&^consumerSeekBackfillFlag != 0 {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the flags %#02x have bits with no meaning", flags)
	}
	s := ConsumerTenantStats{
		SeekEpoch: streamkey.SeekEpoch(n(0)), OutOfStreamBytes: n(1), DLQCount: n(2), DLQBytes: n(3), HeldCount: n(4), MinHeldPos: ids.StreamPos(n(5)), NextEnqueueSeq: EnqueueSeq(n(6)),
		SeekFloorSeq: ids.StreamSeq(n(7)), InStreamRedrivenBytes: n(9),
		InStream: decodeBandCounts(bands), OutOfStream: decodeBandCounts(bands[consumerBandCountsSize:]),
		OldestDLQAt: at(0), LastQueuedAt: at(1), SeekFloorAt: at(2), WaitDueAt: at(5),
		SeekFloor: floor,
	}
	backfill := ConsumerSeekBackfill{At: at(3), Seq: ids.StreamSeq(n(8)), Until: at(4)}
	switch {
	case flags&consumerSeekBackfillFlag != 0:
		s.SeekBackfill = opt.Some(backfill)
	case backfill != ConsumerSeekBackfill{}:
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the cursor of a backfill is set with no backfill")
	}
	return s, nil
}

// ConsumerEvent is what the state of a Consumer keeps of an event: all that
// a delivery and the DLQ need without the bytes of the event.
type ConsumerEvent struct {
	streamkey.StreamEventRef
	Seq ids.StreamSeq
	// EmittedAt is the commit time of the event, and VisibleAt the time from
	// which it is visible, in microseconds since the Unix epoch.
	EmittedAt ids.EpochMicros
	VisibleAt ids.EpochMicros
	// OrderingKey is the ordering key of the event, when it has one.
	OrderingKey opt.Val[string]
}

// consumerEventFixedSize is the size of the fixed fields of a ConsumerEvent.
const consumerEventFixedSize = 8 + 4 + 8 + 8 + 8

// consumerEventSize returns the size of a ConsumerEvent whose ordering key
// has orderingKey bytes, or that has none.
func consumerEventSize(orderingKey opt.Val[int]) int {
	return consumerEventFixedSize + keyenc.OptionalSize(orderingKey)
}

// ConsumerPendingSize returns the size of the value that
// EncodeConsumerPending makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them, with the counts of its deliveries and of its DEFERs when
// counts is true: when one of them is not 0.
func ConsumerPendingSize(orderingKey, lastError opt.Val[int], counts bool) int {
	n := consumerEventSize(orderingKey) + 8 + 1 + keyenc.OptionalSize(lastError)
	if counts {
		n += 16
	}
	return n
}

// ConsumerInflightSize returns the size of the value that
// EncodeConsumerInflight makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them.
func ConsumerInflightSize(orderingKey, lastError opt.Val[int]) int {
	return consumerEventSize(orderingKey) + 1 + 10*8 + 1 + keyenc.OptionalSize(lastError)
}

// ConsumerDeadLetterSize returns the size of the value that
// EncodeConsumerDeadLetter makes of an event whose ordering key has
// orderingKey bytes and whose last error has lastError bytes, or that has
// none of them.
func ConsumerDeadLetterSize(orderingKey, lastError opt.Val[int]) int {
	return consumerEventSize(orderingKey) + 3*8 + 1 + keyenc.OptionalSize(lastError)
}

func appendConsumerEvent(v []byte, e ConsumerEvent) []byte {
	v = binary.BigEndian.AppendUint64(streamkey.AppendEventRef(v, e.StreamEventRef), uint64(e.Seq))
	v = keyenc.AppendTime(keyenc.AppendTime(v, e.EmittedAt), e.VisibleAt)
	return keyenc.AppendOptional(v, e.OrderingKey)
}

// consumerEvent reads the fields that appendConsumerEvent appended at the
// start of the value of r.
func consumerEvent(r *keyenc.FieldReader) ConsumerEvent {
	if r.Err() != nil {
		return ConsumerEvent{}
	}
	if n := r.Len(); n < consumerEventFixedSize {
		r.Fail(fmt.Errorf("decode the value of %s: it has %d bytes, want at least %d", r.What(), n, consumerEventFixedSize))
		return ConsumerEvent{}
	}
	v := r.Fixed(consumerEventFixedSize)
	e := ConsumerEvent{StreamEventRef: streamkey.ReadEventRef(v), Seq: ids.StreamSeq(binary.BigEndian.Uint64(v[12:])), EmittedAt: keyenc.DecodeTime(v[20:]), VisibleAt: keyenc.DecodeTime(v[28:])}
	e.OrderingKey = r.Optional()
	return e
}

// ConsumerPending is the value of a key of an event that waits for a
// delivery.
type ConsumerPending struct {
	Event ConsumerEvent
	// RedriveCount is the number of the times that REDRIVE moved the event
	// back from the DLQ, and FromRedrive says that the event came back from
	// the DLQ.
	RedriveCount uint64
	FromRedrive  bool
	// DeliverCount and DeferCount are the counts of the deliveries and of
	// the DEFERs that the event keeps for its next delivery, as
	// ConsumerInflight has them. They are 0 for an event that no delivery
	// gave back.
	DeliverCount uint64
	DeferCount   uint64
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave
	// before the event came back from the DLQ, when one gave a reason.
	LastError opt.Val[string]
}

// The bits of the flags of the values of the state of a Consumer.
const (
	consumerFromRedriveFlag byte = 1 << 0
	// consumerHasCountsFlag says that the value of a ConsumerPending has its
	// DeliverCount and its DeferCount. A value whose counts are both 0 has
	// neither the bit nor the counts, so that each ConsumerPending has one
	// encoding.
	consumerHasCountsFlag byte = 1 << 1
)

// EncodeConsumerPending returns the value of a key of an event that waits
// for a delivery.
func EncodeConsumerPending(p ConsumerPending) []byte {
	v := appendConsumerEvent(nil, p.Event)
	v = binary.BigEndian.AppendUint64(v, p.RedriveCount)
	var flags byte
	if p.FromRedrive {
		flags |= consumerFromRedriveFlag
	}
	counts := p.DeliverCount != 0 || p.DeferCount != 0
	if counts {
		flags |= consumerHasCountsFlag
	}
	v = append(v, flags)
	if counts {
		v = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(v, p.DeliverCount), p.DeferCount)
	}
	return keyenc.AppendOptional(v, p.LastError)
}

// DecodeConsumerPending reads a value that EncodeConsumerPending made.
func DecodeConsumerPending(value []byte) (ConsumerPending, error) {
	r := keyenc.NewFieldReader(value, "an event that waits for a delivery")
	p := ConsumerPending{Event: consumerEvent(&r)}
	p.RedriveCount = binary.BigEndian.Uint64(r.Fixed(8))
	flags := r.Flags(consumerFromRedriveFlag | consumerHasCountsFlag)
	p.FromRedrive = flags&consumerFromRedriveFlag != 0
	if flags&consumerHasCountsFlag != 0 {
		v := r.Fixed(16)
		p.DeliverCount, p.DeferCount = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:])
		if r.Err() == nil && p.DeliverCount == 0 && p.DeferCount == 0 {
			r.Fail(fmt.Errorf("decode the value of %s: it has the counts of its deliveries and of its DEFERs, and both are 0", r.What()))
		}
	}
	p.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerPending{}, err
	}
	return p, nil
}

// ConsumerInflight is the value of a key of an event in process.
type ConsumerInflight struct {
	Event ConsumerEvent
	// State is the state of the event, and DueAt the time of its next
	// change, in microseconds since the Unix epoch: the end of its ack_wait
	// in delivery, and the time of its next delivery when it waits for a
	// redelivery or is deferred. It is the time of the key of the event by
	// state.
	State ConsumerDeliveryState
	DueAt ids.EpochMicros
	// Place is the place of the event in the order of the delivery, which
	// it keeps while it is in process.
	Place ConsumerQueuePos
	// DeliveredAt is the leader time of the last delivery of the event, in
	// microseconds since the Unix epoch.
	DeliveredAt ids.EpochMicros
	// AckWaitMicros is the ack_wait of the delivery, as the Consumer had it
	// when it delivered the event, and Token the token of its receipt.
	// ReceiptSeekEpoch is the SEEK epoch of the tenant that the receipt of
	// the delivery names.
	AckWaitMicros    ids.DurationMicros
	Token            uint64
	ReceiptSeekEpoch streamkey.SeekEpoch
	// DeliverCount is the number of the deliveries of the event since it
	// became visible or came back from the DLQ, without the deliveries after
	// a DEFER, DeferCount the number of its DEFERs, and RedriveCount the
	// number of the times that it came back from the DLQ.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave,
	// when one gave a reason.
	LastError opt.Val[string]
	// FromRedrive says that the event came back from the DLQ.
	FromRedrive bool
}

// Delivering reports whether the event of f is in delivery.
func (f ConsumerInflight) Delivering() bool { return f.State == StateDelivering }

// EncodeConsumerInflight returns the value of a key of an event in process.
func EncodeConsumerInflight(f ConsumerInflight) []byte {
	v := appendConsumerEvent(nil, f.Event)
	v = append(v, byte(f.State))
	v = appendPlace(keyenc.AppendTime(keyenc.AppendDuration(keyenc.AppendTime(v, f.DueAt), f.AckWaitMicros), f.DeliveredAt), f.Place)
	for _, n := range []uint64{f.Token, uint64(f.ReceiptSeekEpoch), f.DeliverCount, f.DeferCount, f.RedriveCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	var flags byte
	if f.FromRedrive {
		flags |= consumerFromRedriveFlag
	}
	v = append(v, flags)
	return keyenc.AppendOptional(v, f.LastError)
}

// DecodeConsumerInflight reads a value that EncodeConsumerInflight made.
func DecodeConsumerInflight(value []byte) (ConsumerInflight, error) {
	r := keyenc.NewFieldReader(value, "an event in process")
	f := ConsumerInflight{Event: consumerEvent(&r)}
	f.State = ConsumerDeliveryState(r.Fixed(1)[0])
	if r.Err() == nil && !f.State.valid() {
		r.Fail(fmt.Errorf("decode the value of an event in process: the state %d has no meaning", f.State))
	}
	v := r.Fixed(10 * 8)
	f.DueAt, f.AckWaitMicros, f.DeliveredAt = keyenc.DecodeTime(v), keyenc.DecodeDuration(v[8:]), keyenc.DecodeTime(v[16:])
	f.Place = decodePlace(v[24:])
	n := func(i int) uint64 { return binary.BigEndian.Uint64(v[40+8*i:]) }
	f.Token, f.ReceiptSeekEpoch, f.DeliverCount, f.DeferCount, f.RedriveCount = n(0), streamkey.SeekEpoch(n(1)), n(2), n(3), n(4)
	f.FromRedrive = r.Flags(consumerFromRedriveFlag)&consumerFromRedriveFlag != 0
	f.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerInflight{}, err
	}
	return f, nil
}

// ConsumerUnsettled is the value of a key of an event that is not settled,
// by sequence number, and of an event in process by state: what finds its
// state, which the place of the event and its event ID give.
type ConsumerUnsettled struct {
	EventID [16]byte
	// Pos is the position of the event in the Stream layer.
	Pos   ids.StreamPos
	Place ConsumerQueuePos
}

// EncodeConsumerUnsettled returns the value of a key of an event that is not
// settled.
func EncodeConsumerUnsettled(u ConsumerUnsettled) []byte {
	v := append(make([]byte, 0, ConsumerUnsettledValueSize), u.EventID[:]...)
	return appendPlace(binary.BigEndian.AppendUint64(v, uint64(u.Pos)), u.Place)
}

// DecodeConsumerUnsettled reads a value that EncodeConsumerUnsettled made.
func DecodeConsumerUnsettled(value []byte) (ConsumerUnsettled, error) {
	if len(value) != ConsumerUnsettledValueSize {
		return ConsumerUnsettled{}, fmt.Errorf("decode an event that is not settled: the value has %d bytes, want %d", len(value), ConsumerUnsettledValueSize)
	}
	return ConsumerUnsettled{EventID: [16]byte(value), Pos: ids.StreamPos(binary.BigEndian.Uint64(value[16:])), Place: decodePlace(value[24:])}, nil
}

// DeadLetterReason is why an event moved to the DLQ.
type DeadLetterReason byte

const (
	// DeadLetterMaxDeliver is an event whose deliveries reached max_deliver.
	DeadLetterMaxDeliver DeadLetterReason = 1
	// DeadLetterTerm is an event that a TERM moved.
	DeadLetterTerm DeadLetterReason = 2
	// DeadLetterMaxDefer is an event whose DEFERs reached max_defer, and
	// that a DEFER moved.
	DeadLetterMaxDefer DeadLetterReason = 3
)

// ConsumerDeadLetter is the value of a key of an event in the DLQ.
type ConsumerDeadLetter struct {
	Event  ConsumerEvent
	Reason DeadLetterReason
	// LastError is the last reason that a NAK, a DEFER, or a TERM gave,
	// when one gave a reason.
	LastError opt.Val[string]
	// DeliverCount is the number of the deliveries before the event moved to
	// the DLQ, DeferCount the number of its DEFERs, and RedriveCount the
	// number of the times that it came back from the DLQ before.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
}

// EncodeConsumerDeadLetter returns the value of a key of an event in the DLQ.
func EncodeConsumerDeadLetter(d ConsumerDeadLetter) []byte {
	v := appendConsumerEvent(nil, d.Event)
	for _, n := range []uint64{d.DeliverCount, d.DeferCount, d.RedriveCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	v = append(v, byte(d.Reason))
	return keyenc.AppendOptional(v, d.LastError)
}

// DecodeConsumerDeadLetter reads a value that EncodeConsumerDeadLetter made.
func DecodeConsumerDeadLetter(value []byte) (ConsumerDeadLetter, error) {
	r := keyenc.NewFieldReader(value, "an event in the DLQ")
	d := ConsumerDeadLetter{Event: consumerEvent(&r)}
	v := r.Fixed(3 * 8)
	d.DeliverCount, d.DeferCount, d.RedriveCount = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), binary.BigEndian.Uint64(v[16:])
	d.Reason = DeadLetterReason(r.Fixed(1)[0])
	if r.Err() == nil && (d.Reason < DeadLetterMaxDeliver || d.Reason > DeadLetterMaxDefer) {
		r.Fail(fmt.Errorf("decode the value of an event in the DLQ: the reason %d has no meaning", d.Reason))
	}
	d.LastError = r.Optional()
	if err := r.End(); err != nil {
		return ConsumerDeadLetter{}, err
	}
	return d, nil
}

// EncodeConsumerTimeValue returns the value of a key of an event in the DLQ
// by event ID: the time at which the event moved to the DLQ, in microseconds
// since the Unix epoch.
func EncodeConsumerTimeValue(at ids.EpochMicros) []byte {
	return keyenc.AppendTime(make([]byte, 0, ConsumerTimeValueSize), at)
}

// DecodeConsumerTimeValue reads a value that EncodeConsumerTimeValue made.
func DecodeConsumerTimeValue(value []byte) (ids.EpochMicros, error) {
	if len(value) != ConsumerTimeValueSize {
		return 0, fmt.Errorf("decode the time of an event in the DLQ: the value has %d bytes, want %d", len(value), ConsumerTimeValueSize)
	}
	return keyenc.DecodeTime(value), nil
}

// EncodeConsumerHeldCount returns the value of a key of a held position:
// the number of the events that hold it.
func EncodeConsumerHeldCount(count uint64) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, ConsumerCountValueSize), count)
}

// DecodeConsumerHeldCount reads a value that EncodeConsumerHeldCount made.
// It fails on the count 0: a position that no event holds has no key.
func DecodeConsumerHeldCount(value []byte) (uint64, error) {
	if len(value) != ConsumerCountValueSize {
		return 0, fmt.Errorf("decode the count of a held position: the value has %d bytes, want %d", len(value), ConsumerCountValueSize)
	}
	n := binary.BigEndian.Uint64(value)
	if n == 0 {
		return 0, fmt.Errorf("decode the count of a held position: the count is 0, and a position with no event has no key")
	}
	return n, nil
}
