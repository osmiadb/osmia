package keyspace

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The keys of the kind consumer_state hold the state of one Consumer on one
// shard. After its prefix, the consumer ID and the tenant part, a key has
// one byte that says what it is.
//
// Three of them hold the state of the whole shard, and have the prefix of no
// tenant:
//
//   - 0x00, the state of the Consumer on the shard: prefix || 0x00. The
//     value is a ConsumerShardMeta.
//   - 0x0B, the oldest event in the DLQ of each tenant with events in the
//     DLQ: prefix || 0x0B || oldest_dlq_at || tenant part. The value is
//     empty.
//   - 0x0C, the tenants whose last SEEK still gives them events in later
//     entries: prefix || 0x0C || tenant part. The value is empty.
//
// The keys 0x0B and 0x0C are the only keys under the prefix of no tenant
// that name another tenant, so the removal of the state of a tenant removes
// such keys with the range of the tenant. They come after every key of the
// tenants (ConsumerShardTailSpan).
//
// The others hold the state of the Consumer for one tenant, or for the
// events with no tenant:
//
//   - 0x01, the counts of the tenant: prefix || 0x01. The value is a
//     ConsumerTenantStats.
//   - 0x02, the events that wait for a delivery, in the order of their
//     delivery: prefix || 0x02 || queued_at || queue_gen || seq ||
//     event_id. The value is a ConsumerPending. ConsumerQueuePos says what
//     the place of an event in this order is.
//   - 0x03, the events in delivery or waiting for a redelivery: prefix ||
//     0x03 || event_id. The value is a ConsumerInflight.
//   - 0x04, the times at which a delivery expires or a redelivery is due:
//     prefix || 0x04 || due_at || seq || event_id. The value is empty.
//   - 0x05, the ordering keys of the events in delivery or waiting for a
//     redelivery: prefix || 0x05 || ordering_key. The value is the event ID.
//   - 0x06, the positions of the Stream layer that the events that came
//     back from the DLQ hold: prefix || 0x06 || pos. The value is the
//     number of such events at the position, more than 0.
//   - 0x07, the events that left the DLQ while the last SEEK still gives
//     events in later entries, which it does not give: prefix || 0x07 ||
//     visible_at || seq. The value is empty.
//   - 0x08, the events in the DLQ, in the order of the time at which they
//     moved there: prefix || 0x08 || dead_lettered_at || event_id. The
//     value is a ConsumerDeadLetter.
//   - 0x09, the events in the DLQ by event ID: prefix || 0x09 || event_id.
//     The value is the time at which the event moved to the DLQ.
//   - 0x0A, the positions of the Stream layer that the events in the DLQ
//     hold: prefix || 0x0A || pos. The value is the number of such events
//     at the position, more than 0.
//
// The keys 0x02 to 0x07 are the state that a SEEK replaces
// (ConsumerTransientSpan). The keys 0x08 to 0x0A are the DLQ, which a SEEK
// keeps.
//
// The keys have the encodings of the keys of the kind stream_event: a
// sequence number, a queue_gen, and a position are 8 bytes, and an event ID
// 16 bytes, in big endian order, a time in microseconds since the Unix epoch
// is 8 bytes
// in the encoding that keeps the order of the values, and an ordering key
// has the encoding of a string. The values have the encodings of the values
// of the kind stream_event.

// The bytes after the prefix of a key of the kind consumer_state.
const (
	consumerShardMetaMark   byte = 0x00
	consumerTenantStatsMark byte = 0x01
	consumerPendingMark     byte = 0x02
	consumerInflightMark    byte = 0x03
	consumerTimerMark       byte = 0x04
	consumerOrderingMark    byte = 0x05
	consumerRedrivePosMark  byte = 0x06
	consumerSeekSkipMark    byte = 0x07
	consumerDLQMark         byte = 0x08
	consumerDLQByIDMark     byte = 0x09
	consumerDLQPosMark      byte = 0x0A
	consumerDLQAgeMark      byte = 0x0B
	consumerSeekMark        byte = 0x0C
)

// The sizes of the fixed values of the keys of the kind consumer_state.
const (
	consumerShardMetaValueSize   = 8 + 1 + 6*8
	consumerTenantStatsValueSize = 12*8 + 2 + 5*8
	consumerTimeValueSize        = 8
	consumerCountValueSize       = 8
)

// consumerKey returns the prefix of the keys of the Consumer and the tenant,
// with mark after it.
func consumerKey(consumerID uint64, tenant Tenant, mark byte) ([]byte, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

// consumerShardKey returns the prefix of the keys of the Consumer with the
// prefix of no tenant, with mark after it.
func consumerShardKey(consumerID uint64, mark byte) []byte {
	key, err := consumerKey(consumerID, NoTenant(), mark)
	if err != nil {
		// The encoding of no tenant has no tenant ID that can fail.
		panic(fmt.Sprintf("keyspace: the prefix of no tenant: %v", err))
	}
	return key
}

// consumerSpan returns the range of the keys of the Consumer and the tenant
// with mark after their prefix.
func consumerSpan(consumerID uint64, tenant Tenant, mark byte) (Span, error) {
	key, err := consumerKey(consumerID, tenant, mark)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// cutConsumerKey reads the consumer ID and the tenant of a key of the kind
// consumer_state, and checks that mark follows them. rest is the bytes after
// mark.
func cutConsumerKey(key []byte, mark byte, what string) (consumerID uint64, tenant Tenant, rest []byte, err error) {
	consumerID, tenant, rest, err = DecodeConsumerStatePrefix(key)
	if err != nil {
		return 0, Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, Tenant{}, nil, fmt.Errorf("decode a consumer_state key: the key is not a key %s", what)
	}
	return consumerID, tenant, rest[1:], nil
}

// cutConsumerKeySize is cutConsumerKey for a key with size bytes after mark.
func cutConsumerKeySize(key []byte, mark byte, size int, what string) (consumerID uint64, tenant Tenant, rest []byte, err error) {
	consumerID, tenant, rest, err = cutConsumerKey(key, mark, what)
	if err != nil {
		return 0, Tenant{}, nil, err
	}
	if len(rest) != size {
		return 0, Tenant{}, nil, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after its mark, want %d", what, len(rest), size)
	}
	return consumerID, tenant, rest, nil
}

// cutShardKey checks that a key that cutConsumerKey read has the prefix of
// no tenant, as the keys of the state of the shard have.
func cutShardKey(tenant Tenant, err error, what string) error {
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
func NewConsumerTenantKeys(consumerID uint64, tenant Tenant) (ConsumerTenantKeys, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return ConsumerTenantKeys{}, err
	}
	return ConsumerTenantKeys{prefix: prefix}, nil
}

func (k ConsumerTenantKeys) key(mark byte) []byte { return markKey(k.prefix, mark) }
func (k ConsumerTenantKeys) span(mark byte) Span  { return markSpan(k.prefix, mark, mark+1) }

// StatsKey returns the key of the counts of the tenant
// (ConsumerTenantStatsKey).
func (k ConsumerTenantKeys) StatsKey() []byte { return k.key(consumerTenantStatsMark) }

// StateSpan returns the range of the keys of the state of the tenant
// (ConsumerTenantStateSpan).
func (k ConsumerTenantKeys) StateSpan() Span {
	return markSpan(k.prefix, consumerTenantStatsMark, consumerDLQAgeMark)
}

// PendingSpan returns the range of the keys of the events that wait for a
// delivery (ConsumerPendingSpan).
func (k ConsumerTenantKeys) PendingSpan() Span { return k.span(consumerPendingMark) }

// InflightSpan returns the range of the keys of the events in delivery or
// waiting for a redelivery (ConsumerInflightSpan).
func (k ConsumerTenantKeys) InflightSpan() Span { return k.span(consumerInflightMark) }

// TimerSpan returns the range of the keys of the times of the deliveries
// (ConsumerTimerSpan).
func (k ConsumerTenantKeys) TimerSpan() Span { return k.span(consumerTimerMark) }

// DLQSpan returns the range of the keys of the events in the DLQ
// (ConsumerDLQSpan).
func (k ConsumerTenantKeys) DLQSpan() Span { return k.span(consumerDLQMark) }

// DLQPosSpan and RedrivePosSpan return the ranges of the keys of the
// positions that the events in the DLQ and the events that came back from it
// hold (ConsumerHeldPosSpan with HeldByDLQ and HeldByRedrive).
func (k ConsumerTenantKeys) DLQPosSpan() Span     { return k.span(consumerDLQPosMark) }
func (k ConsumerTenantKeys) RedrivePosSpan() Span { return k.span(consumerRedrivePosMark) }

// HeldPosSpan returns the range of the keys of the positions that h holds
// (ConsumerHeldPosSpan).
func (k ConsumerTenantKeys) HeldPosSpan(h ConsumerHolder) (Span, error) {
	mark, err := h.mark()
	if err != nil {
		return Span{}, err
	}
	return k.span(mark), nil
}

// ConsumerTenantStateSpan returns the range of the keys of the state of the
// Consumer for the tenant: all the keys of the tenant, without the keys of
// the state of the shard that the prefix of no tenant also has.
func ConsumerTenantStateSpan(consumerID uint64, tenant Tenant) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.StateSpan(), nil
}

// ConsumerTenantEndMark is the byte after the prefix of a tenant at the end
// of ConsumerTenantStateSpan: the keys of the state of a tenant have a lower
// byte there, and the keys of the state of the shard after them have it or
// a higher one.
const ConsumerTenantEndMark = consumerDLQAgeMark

// ConsumerTransientSpan returns the range of the keys of the state of the
// Consumer for the tenant that a SEEK replaces: the events that wait for a
// delivery, the events in delivery or waiting for a redelivery with their
// times and ordering keys, the positions that the events that came back
// from the DLQ hold, and the events that the SEEK does not give. The DLQ is
// not in it.
func ConsumerTransientSpan(consumerID uint64, tenant Tenant) (Span, error) {
	start, err := consumerKey(consumerID, tenant, consumerPendingMark)
	if err != nil {
		return Span{}, err
	}
	end := append(start[:len(start)-1:len(start)-1], consumerDLQMark)
	return Span{Start: start, End: end}, nil
}

// ConsumerShardTailSpan returns the range of the keys of the state of the
// shard that come after the keys of every tenant of the Consumer: the keys
// of the oldest events of the DLQs of the tenants, and of the tenants whose
// SEEK gives events in later entries.
func ConsumerShardTailSpan(consumerID uint64) Span {
	start := consumerShardKey(consumerID, consumerDLQAgeMark)
	return Span{Start: start, End: prefixSpan(start[:len(start)-1]).End}
}

// ConsumerShardMetaKey returns the key of the state of the Consumer on the
// shard.
func ConsumerShardMetaKey(consumerID uint64) []byte {
	return consumerShardKey(consumerID, consumerShardMetaMark)
}

// DecodeConsumerShardMetaKey reads a key that ConsumerShardMetaKey made.
func DecodeConsumerShardMetaKey(key []byte) (consumerID uint64, err error) {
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
func ConsumerDLQAgeKey(consumerID uint64, deadLetteredAt int64, tenant Tenant) ([]byte, error) {
	key := keyenc.AppendInt64(consumerShardKey(consumerID, consumerDLQAgeMark), deadLetteredAt)
	key, err := appendTenant(key, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.ConsumerState.Name(), err)
	}
	return key, nil
}

// DecodeConsumerDLQAgeKey reads a key that ConsumerDLQAgeKey made.
func DecodeConsumerDLQAgeKey(key []byte) (consumerID uint64, deadLetteredAt int64, tenant Tenant, err error) {
	const what = "of the oldest event in the DLQ of a tenant"
	consumerID, prefixTenant, rest, err := cutConsumerKey(key, consumerDLQAgeMark, what)
	if err := cutShardKey(prefixTenant, err, what); err != nil {
		return 0, 0, Tenant{}, err
	}
	deadLetteredAt, rest, err = keyenc.DecodeInt64(rest)
	if err != nil {
		return 0, 0, Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	tenant, rest, err = decodeTenant(rest)
	if err != nil {
		return 0, 0, Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, 0, Tenant{}, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the tenant", what, len(rest))
	}
	return consumerID, deadLetteredAt, tenant, nil
}

// ConsumerDLQAgeSpan returns the range of the keys of the oldest events in
// the DLQ of the tenants of the Consumer.
func ConsumerDLQAgeSpan(consumerID uint64) Span {
	return prefixSpan(consumerShardKey(consumerID, consumerDLQAgeMark))
}

// ConsumerSeekKey returns the key that says that the last SEEK of the
// Consumer for the tenant gives events in later entries. It fails when the
// tenant ID has the byte that ends a tenant ID in a key.
func ConsumerSeekKey(consumerID uint64, tenant Tenant) ([]byte, error) {
	key, err := appendTenant(consumerShardKey(consumerID, consumerSeekMark), tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.ConsumerState.Name(), err)
	}
	return key, nil
}

// DecodeConsumerSeekKey reads a key that ConsumerSeekKey made.
func DecodeConsumerSeekKey(key []byte) (consumerID uint64, tenant Tenant, err error) {
	const what = "of a tenant whose SEEK goes on"
	consumerID, prefixTenant, rest, err := cutConsumerKey(key, consumerSeekMark, what)
	if err := cutShardKey(prefixTenant, err, what); err != nil {
		return 0, Tenant{}, err
	}
	tenant, rest, err = decodeTenant(rest)
	if err != nil {
		return 0, Tenant{}, fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, Tenant{}, fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the tenant", what, len(rest))
	}
	return consumerID, tenant, nil
}

// ConsumerSeekSpan returns the range of the keys of the tenants of the
// Consumer whose SEEK gives events in later entries.
func ConsumerSeekSpan(consumerID uint64) Span {
	return prefixSpan(consumerShardKey(consumerID, consumerSeekMark))
}

// ConsumerTenantStatsKey returns the key of the counts of the Consumer for
// the tenant. It fails when the tenant ID has the byte that ends a tenant ID
// in a key, as each key of the state of a tenant does.
func ConsumerTenantStatsKey(consumerID uint64, tenant Tenant) ([]byte, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return nil, err
	}
	return k.StatsKey(), nil
}

// DecodeConsumerTenantStatsKey reads a key that ConsumerTenantStatsKey made.
func DecodeConsumerTenantStatsKey(key []byte) (consumerID uint64, tenant Tenant, err error) {
	consumerID, tenant, _, err = cutConsumerKeySize(key, consumerTenantStatsMark, 0, "of the counts of a tenant")
	return consumerID, tenant, err
}

// ConsumerQueuePos is the place of an event in the order of the delivery of
// the events of a tenant that wait for a delivery, from the first: by
// QueuedAt, then by Gen, then by Seq, and then by the event ID.
//
// An event that becomes visible has the place {visible_at, 0, seq}, which
// the event alone gives. An event that REDRIVE moved back from the DLQ has
// the place {QueuedAt, Gen, seq} with a Gen above 0: QueuedAt and Gen are
// after the place of each event that waited before it
// (ConsumerTenantStats.LastQueuedAt and LastQueueGen).
type ConsumerQueuePos struct {
	// QueuedAt is the time at which the event joined the queue, in
	// microseconds since the Unix epoch, and Gen tells apart the REDRIVEs of
	// one such time.
	QueuedAt int64
	Gen      uint64
	Seq      uint64
}

// VisibleQueuePos returns the place of the event ev that became visible.
func VisibleQueuePos(ev ConsumerEvent) ConsumerQueuePos {
	return ConsumerQueuePos{QueuedAt: ev.VisibleAt, Seq: ev.Seq}
}

// ConsumerPendingKey returns the key of the event eventID of the tenant that
// waits for a delivery by the Consumer, at the place pos.
func ConsumerPendingKey(consumerID uint64, tenant Tenant, pos ConsumerQueuePos, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerPendingMark)
	if err != nil {
		return nil, err
	}
	key = binary.BigEndian.AppendUint64(keyenc.AppendInt64(key, pos.QueuedAt), pos.Gen)
	return append(binary.BigEndian.AppendUint64(key, pos.Seq), eventID[:]...), nil
}

// DecodeConsumerPendingKey reads a key that ConsumerPendingKey made.
func DecodeConsumerPendingKey(key []byte) (consumerID uint64, tenant Tenant, pos ConsumerQueuePos, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerPendingMark, 8+8+8+16, "of an event that waits for a delivery")
	if err != nil {
		return 0, Tenant{}, ConsumerQueuePos{}, eventID, err
	}
	pos.QueuedAt, rest, _ = keyenc.DecodeInt64(rest)
	pos.Gen, pos.Seq = binary.BigEndian.Uint64(rest), binary.BigEndian.Uint64(rest[8:])
	return consumerID, tenant, pos, [16]byte(rest[16:]), nil
}

// ConsumerPendingSpan returns the range of the keys of the events of the
// tenant that wait for a delivery by the Consumer.
func ConsumerPendingSpan(consumerID uint64, tenant Tenant) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.PendingSpan(), nil
}

// ConsumerInflightKey returns the key of the event eventID of the tenant
// that the Consumer delivered, or that waits for a redelivery.
func ConsumerInflightKey(consumerID uint64, tenant Tenant, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerInflightMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeConsumerInflightKey reads a key that ConsumerInflightKey made.
func DecodeConsumerInflightKey(key []byte) (consumerID uint64, tenant Tenant, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerInflightMark, 16, "of an event in delivery")
	if err != nil {
		return 0, Tenant{}, eventID, err
	}
	return consumerID, tenant, [16]byte(rest), nil
}

// ConsumerInflightSpan returns the range of the keys of the events of the
// tenant that the Consumer delivered, or that wait for a redelivery.
func ConsumerInflightSpan(consumerID uint64, tenant Tenant) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.InflightSpan(), nil
}

// ConsumerTimerKey returns the key of the time dueAt, in microseconds since
// the Unix epoch, at which the delivery of the event eventID of the tenant,
// with the sequence number seq, expires, or its redelivery is due.
func ConsumerTimerKey(consumerID uint64, tenant Tenant, dueAt int64, seq uint64, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerTimerMark)
	if err != nil {
		return nil, err
	}
	return append(appendTimeSeq(key, dueAt, seq), eventID[:]...), nil
}

// DecodeConsumerTimerKey reads a key that ConsumerTimerKey made.
func DecodeConsumerTimerKey(key []byte) (consumerID uint64, tenant Tenant, dueAt int64, seq uint64, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerTimerMark, 8+8+16, "of the time of a delivery")
	if err != nil {
		return 0, Tenant{}, 0, 0, eventID, err
	}
	dueAt, seq, _ = decodeTimeSeq(rest[:16], "of the times of the deliveries")
	return consumerID, tenant, dueAt, seq, [16]byte(rest[16:]), nil
}

// ConsumerTimerSpan returns the range of the keys of the times of the
// deliveries of the events of the tenant.
func ConsumerTimerSpan(consumerID uint64, tenant Tenant) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.TimerSpan(), nil
}

// ConsumerOrderingKey returns the key of the ordering key orderingKey of the
// tenant, which an event in delivery or waiting for a redelivery holds.
func ConsumerOrderingKey(consumerID uint64, tenant Tenant, orderingKey string) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerOrderingMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendString(key, orderingKey), nil
}

// DecodeConsumerOrderingKey reads a key that ConsumerOrderingKey made.
func DecodeConsumerOrderingKey(key []byte) (consumerID uint64, tenant Tenant, orderingKey string, err error) {
	const what = "of an ordering key in delivery"
	consumerID, tenant, rest, err := cutConsumerKey(key, consumerOrderingMark, what)
	if err != nil {
		return 0, Tenant{}, "", err
	}
	orderingKey, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, Tenant{}, "", fmt.Errorf("decode a consumer_state key %s: %w", what, err)
	}
	if len(rest) != 0 {
		return 0, Tenant{}, "", fmt.Errorf("decode a consumer_state key %s: the key has %d bytes after the ordering key", what, len(rest))
	}
	return consumerID, tenant, orderingKey, nil
}

// ConsumerOrderingSpan returns the range of the keys of the ordering keys of
// the tenant that events in delivery or waiting for a redelivery hold.
func ConsumerOrderingSpan(consumerID uint64, tenant Tenant) (Span, error) {
	return consumerSpan(consumerID, tenant, consumerOrderingMark)
}

// ConsumerDLQKey returns the key of the event eventID of the tenant in the
// DLQ of the Consumer, which moved there at deadLetteredAt, in microseconds
// since the Unix epoch.
func ConsumerDLQKey(consumerID uint64, tenant Tenant, deadLetteredAt int64, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQMark)
	if err != nil {
		return nil, err
	}
	return append(keyenc.AppendInt64(key, deadLetteredAt), eventID[:]...), nil
}

// DecodeConsumerDLQKey reads a key that ConsumerDLQKey made.
func DecodeConsumerDLQKey(key []byte) (consumerID uint64, tenant Tenant, deadLetteredAt int64, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerDLQMark, 8+16, "of an event in the DLQ")
	if err != nil {
		return 0, Tenant{}, 0, eventID, err
	}
	deadLetteredAt, rest, _ = keyenc.DecodeInt64(rest)
	return consumerID, tenant, deadLetteredAt, [16]byte(rest), nil
}

// ConsumerDLQSpan returns the range of the keys of the events of the tenant
// in the DLQ of the Consumer.
func ConsumerDLQSpan(consumerID uint64, tenant Tenant) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.DLQSpan(), nil
}

// ConsumerDLQByIDKey returns the key of the event eventID of the tenant in
// the DLQ of the Consumer, by its event ID.
func ConsumerDLQByIDKey(consumerID uint64, tenant Tenant, eventID [16]byte) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQByIDMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeConsumerDLQByIDKey reads a key that ConsumerDLQByIDKey made.
func DecodeConsumerDLQByIDKey(key []byte) (consumerID uint64, tenant Tenant, eventID [16]byte, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerDLQByIDMark, 16, "of an event in the DLQ by event ID")
	if err != nil {
		return 0, Tenant{}, eventID, err
	}
	return consumerID, tenant, [16]byte(rest), nil
}

// ConsumerDLQByIDSpan returns the range of the keys of the events of the
// tenant in the DLQ of the Consumer, by event ID.
func ConsumerDLQByIDSpan(consumerID uint64, tenant Tenant) (Span, error) {
	return consumerSpan(consumerID, tenant, consumerDLQByIDMark)
}

// ConsumerHolder is what holds a position of the Stream layer for a
// Consumer: an event in its DLQ, or an event that came back from it and
// waits for a delivery, is in delivery, or waits for a redelivery.
type ConsumerHolder byte

// The holders of positions.
const (
	HeldByDLQ ConsumerHolder = iota + 1
	HeldByRedrive
)

// mark returns the mark of the keys of the positions that h holds.
func (h ConsumerHolder) mark() (byte, error) {
	switch h {
	case HeldByDLQ:
		return consumerDLQPosMark, nil
	case HeldByRedrive:
		return consumerRedrivePosMark, nil
	}
	return 0, fmt.Errorf("encode a key of the kind %s: the holder %d has no meaning", keys.ConsumerState.Name(), h)
}

// ConsumerHeldPosKey returns the key of the position pos of the Stream layer
// that events of the tenant that h names hold for the Consumer.
func ConsumerHeldPosKey(consumerID uint64, tenant Tenant, h ConsumerHolder, pos uint64) ([]byte, error) {
	mark, err := h.mark()
	if err != nil {
		return nil, err
	}
	key, err := consumerKey(consumerID, tenant, mark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, pos), nil
}

// DecodeConsumerHeldPosKey reads a key that ConsumerHeldPosKey made.
func DecodeConsumerHeldPosKey(key []byte) (consumerID uint64, tenant Tenant, h ConsumerHolder, pos uint64, err error) {
	consumerID, tenant, rest, err := DecodeConsumerStatePrefix(key)
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	switch {
	case len(rest) > 0 && rest[0] == consumerDLQPosMark:
		h = HeldByDLQ
	case len(rest) > 0 && rest[0] == consumerRedrivePosMark:
		h = HeldByRedrive
	default:
		return 0, Tenant{}, 0, 0, fmt.Errorf("decode a consumer_state key: the key is not a key of a held position")
	}
	if len(rest) != 1+8 {
		return 0, Tenant{}, 0, 0, fmt.Errorf("decode a consumer_state key of a held position: the key has %d bytes after its mark, want 8", len(rest)-1)
	}
	return consumerID, tenant, h, binary.BigEndian.Uint64(rest[1:]), nil
}

// ConsumerHeldPosSpan returns the range of the keys of the positions that
// the events of the tenant that h names hold for the Consumer.
func ConsumerHeldPosSpan(consumerID uint64, tenant Tenant, h ConsumerHolder) (Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.HeldPosSpan(h)
}

// ConsumerSeekSkipKey returns the key of the event of the tenant with the
// visible_at visibleAt, in microseconds since the Unix epoch, and the
// sequence number seq, which left the DLQ of the Consumer while its last
// SEEK gives events in later entries, so that the SEEK does not give it.
func ConsumerSeekSkipKey(consumerID uint64, tenant Tenant, visibleAt int64, seq uint64) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerSeekSkipMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, visibleAt, seq), nil
}

// DecodeConsumerSeekSkipKey reads a key that ConsumerSeekSkipKey made.
func DecodeConsumerSeekSkipKey(key []byte) (consumerID uint64, tenant Tenant, visibleAt int64, seq uint64, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerSeekSkipMark, 8+8, "of an event that a SEEK does not give")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	visibleAt, seq, _ = decodeTimeSeq(rest, "of the events that a SEEK does not give")
	return consumerID, tenant, visibleAt, seq, nil
}

// ConsumerSeekSkipSpan returns the range of the keys of the events of the
// tenant that the last SEEK of the Consumer does not give.
func ConsumerSeekSkipSpan(consumerID uint64, tenant Tenant) (Span, error) {
	return consumerSpan(consumerID, tenant, consumerSeekSkipMark)
}

// ConsumerShardMeta is the value of the key of the state of a Consumer on a
// shard.
type ConsumerShardMeta struct {
	// StartVisibleAt is the visible_at, in microseconds since the Unix
	// epoch, from which the Consumer takes the events, and LatestMode says
	// that it takes only the events that become visible after its creation.
	StartVisibleAt int64
	LatestMode     bool
	// BackfillDone says that the Consumer took every event before its
	// creation that it takes.
	BackfillDone bool
	// ShardInflightCount is the number of the events of the shard in
	// delivery or waiting for a redelivery.
	ShardInflightCount uint64
	// ShardDLQCount is the number of the events of the shard in the DLQ, and
	// ShardDLQBytes the sum of their sizes.
	ShardDLQCount uint64
	ShardDLQBytes uint64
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

// The bits of the flags of a ConsumerShardMeta.
const (
	consumerLatestModeFlag   byte = 1 << 0
	consumerBackfillDoneFlag byte = 1 << 1
)

// EncodeConsumerShardMeta returns the value of the key of the state of a
// Consumer on a shard.
func EncodeConsumerShardMeta(m ConsumerShardMeta) []byte {
	v := appendTime(make([]byte, 0, consumerShardMetaValueSize), m.StartVisibleAt)
	var flags byte
	if m.LatestMode {
		flags |= consumerLatestModeFlag
	}
	if m.BackfillDone {
		flags |= consumerBackfillDoneFlag
	}
	v = append(v, flags)
	for _, n := range []uint64{m.ShardInflightCount, m.ShardDLQCount, m.ShardDLQBytes, m.DroppedUnconsumedCount, m.DLQDroppedCount, m.RedrivenCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	return v
}

// DecodeConsumerShardMeta reads a value that EncodeConsumerShardMeta made.
func DecodeConsumerShardMeta(value []byte) (ConsumerShardMeta, error) {
	if len(value) != consumerShardMetaValueSize {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the value has %d bytes, want %d", len(value), consumerShardMetaValueSize)
	}
	flags := value[8]
	if flags&^(consumerLatestModeFlag|consumerBackfillDoneFlag) != 0 {
		return ConsumerShardMeta{}, fmt.Errorf("decode the state of a Consumer on a shard: the flags %#02x have bits with no meaning", flags)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[9+8*i:]) }
	return ConsumerShardMeta{
		StartVisibleAt: decodeTime(value), LatestMode: flags&consumerLatestModeFlag != 0, BackfillDone: flags&consumerBackfillDoneFlag != 0,
		ShardInflightCount: n(0), ShardDLQCount: n(1), ShardDLQBytes: n(2), DroppedUnconsumedCount: n(3), DLQDroppedCount: n(4),
		RedrivenCount: n(5),
	}, nil
}

// ConsumerTenantStats is the value of the key of the counts of a Consumer for
// a tenant.
type ConsumerTenantStats struct {
	// SeekEpoch is the number of the SEEKs of the tenant, which each receipt
	// names, so that a SEEK makes the receipts before it invalid.
	SeekEpoch uint64
	// LagCount is the number of the events that wait for a delivery,
	// InflightCount the number in delivery or waiting for a redelivery, and
	// BlockedKeyCount the number of the ordering keys that such events hold.
	LagCount        uint64
	InflightCount   uint64
	BlockedKeyCount uint64
	// DLQCount is the number of the events in the DLQ, and DLQBytes the sum
	// of their sizes.
	DLQCount uint64
	DLQBytes uint64
	// OldestPendingAt is the QueuedAt of the first event that waits for a
	// delivery, and OldestDLQAt the time at which the oldest event in the
	// DLQ moved there, both in microseconds since the Unix epoch. Each is 0
	// when its count is 0.
	OldestPendingAt int64
	OldestDLQAt     int64
	// HeldCount is the number of the events that hold their positions in
	// the keys of the held positions: the events in the DLQ (HeldByDLQ), and
	// the events that came back from it and wait for a delivery, are in
	// delivery, or wait for a redelivery (HeldByRedrive). MinHeldPos is the
	// lowest of those positions when HeldCount is more than 0: the part of
	// the key of the Consumer among the lowest positions of the live events
	// of the stream.
	HeldCount  uint64
	MinHeldPos uint64
	// LastQueuedAt and LastQueueGen are the latest ConsumerQueuePos.QueuedAt
	// and ConsumerQueuePos.Gen that an event of the tenant got: no event
	// that waits for a delivery has a later place.
	LastQueuedAt int64
	LastQueueGen uint64
	// SeekFloor says which of the events that become visible the last SEEK
	// of the tenant takes: the events whose visible_at is SeekFloorAt or
	// after it, or whose sequence number is SeekFloorSeq or more. With
	// SeekFloorNone, it takes every event.
	SeekFloor    ConsumerSeekFloor
	SeekFloorAt  int64
	SeekFloorSeq uint64
	// HasSeekBackfill says that the last SEEK gives the tenant the visible
	// events of the Stream in later entries: the events after
	// (SeekBackfillAt, SeekBackfillSeq) in the order of visible_at and then
	// of seq, up to the events whose visible_at is SeekBackfillUntil.
	HasSeekBackfill   bool
	SeekBackfillAt    int64
	SeekBackfillSeq   uint64
	SeekBackfillUntil int64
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
	v := make([]byte, 0, consumerTenantStatsValueSize)
	for _, n := range []uint64{s.SeekEpoch, s.LagCount, s.InflightCount, s.BlockedKeyCount, s.DLQCount, s.DLQBytes} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	v = appendTime(appendTime(v, s.OldestPendingAt), s.OldestDLQAt)
	v = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(v, s.HeldCount), s.MinHeldPos)
	v = binary.BigEndian.AppendUint64(appendTime(v, s.LastQueuedAt), s.LastQueueGen)
	var flags byte
	if s.HasSeekBackfill {
		flags |= consumerSeekBackfillFlag
	}
	v = binary.BigEndian.AppendUint64(appendTime(append(v, byte(s.SeekFloor), flags), s.SeekFloorAt), s.SeekFloorSeq)
	return appendTime(binary.BigEndian.AppendUint64(appendTime(v, s.SeekBackfillAt), s.SeekBackfillSeq), s.SeekBackfillUntil)
}

// DecodeConsumerTenantStats reads a value that EncodeConsumerTenantStats
// made.
func DecodeConsumerTenantStats(value []byte) (ConsumerTenantStats, error) {
	if len(value) != consumerTenantStatsValueSize {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the value has %d bytes, want %d", len(value), consumerTenantStatsValueSize)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[8*i:]) }
	floor, flags, seek := ConsumerSeekFloor(value[96]), value[97], value[98:]
	if floor > SeekFloorSeq {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the bound of the SEEK %d has no meaning", floor)
	}
	if flags&^consumerSeekBackfillFlag != 0 {
		return ConsumerTenantStats{}, fmt.Errorf("decode the counts of a Consumer for a tenant: the flags %#02x have bits with no meaning", flags)
	}
	return ConsumerTenantStats{
		SeekEpoch: n(0), LagCount: n(1), InflightCount: n(2), BlockedKeyCount: n(3), DLQCount: n(4), DLQBytes: n(5),
		OldestPendingAt: decodeTime(value[48:]), OldestDLQAt: decodeTime(value[56:]), HeldCount: n(8), MinHeldPos: n(9),
		LastQueuedAt: decodeTime(value[80:]), LastQueueGen: n(11),
		SeekFloor: floor, SeekFloorAt: decodeTime(seek), SeekFloorSeq: binary.BigEndian.Uint64(seek[8:]),
		HasSeekBackfill: flags&consumerSeekBackfillFlag != 0, SeekBackfillAt: decodeTime(seek[16:]), SeekBackfillSeq: binary.BigEndian.Uint64(seek[24:]),
		SeekBackfillUntil: decodeTime(seek[32:]),
	}, nil
}

// ConsumerEvent is what the state of a Consumer keeps of an event: all that
// a delivery and the DLQ need without the bytes of the event.
type ConsumerEvent struct {
	StreamEventRef
	Seq uint64
	// EmittedAt is the commit time of the event, and VisibleAt the time from
	// which it is visible, in microseconds since the Unix epoch.
	EmittedAt int64
	VisibleAt int64
	Type      string
	// HasOrderingKey says whether the event has an ordering key, and
	// OrderingKey is the key when it has one.
	HasOrderingKey bool
	OrderingKey    string
}

// consumerEventFixedSize is the size of the fixed fields of a ConsumerEvent.
const consumerEventFixedSize = 8 + 4 + 8 + 8 + 8

func appendConsumerEvent(v []byte, e ConsumerEvent) []byte {
	v = binary.BigEndian.AppendUint64(appendRef(v, e.StreamEventRef), e.Seq)
	v = appendTime(appendTime(v, e.EmittedAt), e.VisibleAt)
	v = appendField(v, e.Type)
	return appendOptional(v, e.HasOrderingKey, e.OrderingKey)
}

// consumerEvent reads the fields that appendConsumerEvent appended at the
// start of the value of r.
func (r *fieldReader) consumerEvent() ConsumerEvent {
	if r.err != nil {
		return ConsumerEvent{}
	}
	if len(r.rest) < consumerEventFixedSize {
		r.err = fmt.Errorf("decode the value of %s: it has %d bytes, want at least %d", r.what, len(r.rest), consumerEventFixedSize)
		return ConsumerEvent{}
	}
	v := r.rest
	e := ConsumerEvent{StreamEventRef: decodeRef(v), Seq: binary.BigEndian.Uint64(v[12:]), EmittedAt: decodeTime(v[20:]), VisibleAt: decodeTime(v[28:])}
	r.rest = v[consumerEventFixedSize:]
	e.Type = r.field()
	e.HasOrderingKey, e.OrderingKey = r.optional()
	return e
}

// fixed reads n bytes of fixed fields.
func (r *fieldReader) fixed(n int) []byte {
	if r.err != nil {
		return make([]byte, n)
	}
	if len(r.rest) < n {
		r.err = fmt.Errorf("decode the value of %s: it ends before its fixed fields", r.what)
		return make([]byte, n)
	}
	v := r.rest[:n]
	r.rest = r.rest[n:]
	return v
}

// flags reads a byte of flags with no bit outside mask.
func (r *fieldReader) flags(mask byte) byte {
	f := r.fixed(1)[0]
	if r.err == nil && f&^mask != 0 {
		r.err = fmt.Errorf("decode the value of %s: the flags %#02x have bits with no meaning", r.what, f)
	}
	return f
}

// ConsumerPending is the value of a key of an event that waits for a
// delivery.
type ConsumerPending struct {
	Event ConsumerEvent
	// RedriveCount is the number of the times that REDRIVE moved the event
	// back from the DLQ, and FromRedrive says that the event came back from
	// the DLQ, so that it holds its position.
	RedriveCount uint64
	FromRedrive  bool
	// HasLastError says whether a NAK or a TERM gave a reason before the
	// event came back from the DLQ, and LastError is the last such reason.
	HasLastError bool
	LastError    string
}

// The bits of the flags of the values of the state of a Consumer.
const (
	consumerFromRedriveFlag  byte = 1 << 0
	consumerRetryWaitingFlag byte = 1 << 1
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
	return appendOptional(append(v, flags), p.HasLastError, p.LastError)
}

// DecodeConsumerPending reads a value that EncodeConsumerPending made.
func DecodeConsumerPending(value []byte) (ConsumerPending, error) {
	r := fieldReader{rest: value, what: "an event that waits for a delivery"}
	p := ConsumerPending{Event: r.consumerEvent()}
	p.RedriveCount = binary.BigEndian.Uint64(r.fixed(8))
	p.FromRedrive = r.flags(consumerFromRedriveFlag)&consumerFromRedriveFlag != 0
	p.HasLastError, p.LastError = r.optional()
	if err := r.end(); err != nil {
		return ConsumerPending{}, err
	}
	return p, nil
}

// ConsumerInflight is the value of a key of an event in delivery or waiting
// for a redelivery.
type ConsumerInflight struct {
	Event ConsumerEvent
	// DueAt is the time at which the delivery expires, or at which the
	// redelivery is due when RetryWaiting is true, in microseconds since the
	// Unix epoch: the time of the key of the event among the times of the
	// deliveries.
	DueAt        int64
	RetryWaiting bool
	// DeliveredAt is the leader time of the last delivery of the event, in
	// microseconds since the Unix epoch.
	DeliveredAt int64
	// AckWaitMicros is the ack_wait of the delivery, as the Consumer had it
	// when it delivered the event, and Token the token of its receipt.
	AckWaitMicros int64
	Token         uint64
	// DeliverCount is the number of the deliveries of the event since it
	// became visible or came back from the DLQ, and RedriveCount the number
	// of the times that it came back from the DLQ.
	DeliverCount uint64
	RedriveCount uint64
	// HasLastError says whether a NAK or a TERM gave a reason, and LastError
	// is the last such reason.
	HasLastError bool
	LastError    string
	// FromRedrive says that the event came back from the DLQ, so that it
	// holds its position.
	FromRedrive bool
}

// EncodeConsumerInflight returns the value of a key of an event in delivery
// or waiting for a redelivery.
func EncodeConsumerInflight(f ConsumerInflight) []byte {
	v := appendConsumerEvent(nil, f.Event)
	v = appendTime(appendTime(appendTime(v, f.DueAt), f.AckWaitMicros), f.DeliveredAt)
	for _, n := range []uint64{f.Token, f.DeliverCount, f.RedriveCount} {
		v = binary.BigEndian.AppendUint64(v, n)
	}
	var flags byte
	if f.FromRedrive {
		flags |= consumerFromRedriveFlag
	}
	if f.RetryWaiting {
		flags |= consumerRetryWaitingFlag
	}
	v = append(v, flags)
	return appendOptional(v, f.HasLastError, f.LastError)
}

// DecodeConsumerInflight reads a value that EncodeConsumerInflight made.
func DecodeConsumerInflight(value []byte) (ConsumerInflight, error) {
	r := fieldReader{rest: value, what: "an event in delivery"}
	f := ConsumerInflight{Event: r.consumerEvent()}
	v := r.fixed(6 * 8)
	f.DueAt, f.AckWaitMicros, f.DeliveredAt = decodeTime(v), decodeTime(v[8:]), decodeTime(v[16:])
	f.Token, f.DeliverCount, f.RedriveCount = binary.BigEndian.Uint64(v[24:]), binary.BigEndian.Uint64(v[32:]), binary.BigEndian.Uint64(v[40:])
	flags := r.flags(consumerFromRedriveFlag | consumerRetryWaitingFlag)
	f.FromRedrive, f.RetryWaiting = flags&consumerFromRedriveFlag != 0, flags&consumerRetryWaitingFlag != 0
	f.HasLastError, f.LastError = r.optional()
	if err := r.end(); err != nil {
		return ConsumerInflight{}, err
	}
	return f, nil
}

// DeadLetterReason is why an event moved to the DLQ.
type DeadLetterReason byte

const (
	// DeadLetterMaxDeliver is an event whose deliveries reached max_deliver.
	DeadLetterMaxDeliver DeadLetterReason = 1
	// DeadLetterTerm is an event that a TERM moved.
	DeadLetterTerm DeadLetterReason = 2
)

// ConsumerDeadLetter is the value of a key of an event in the DLQ.
type ConsumerDeadLetter struct {
	Event  ConsumerEvent
	Reason DeadLetterReason
	// HasLastError says whether a NAK or a TERM gave a reason, and LastError
	// is the last such reason.
	HasLastError bool
	LastError    string
	// DeliverCount is the number of the deliveries before the event moved to
	// the DLQ, and RedriveCount the number of the times that it came back
	// from the DLQ before.
	DeliverCount uint64
	RedriveCount uint64
}

// EncodeConsumerDeadLetter returns the value of a key of an event in the DLQ.
func EncodeConsumerDeadLetter(d ConsumerDeadLetter) []byte {
	v := appendConsumerEvent(nil, d.Event)
	v = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(v, d.DeliverCount), d.RedriveCount)
	v = append(v, byte(d.Reason))
	return appendOptional(v, d.HasLastError, d.LastError)
}

// DecodeConsumerDeadLetter reads a value that EncodeConsumerDeadLetter made.
func DecodeConsumerDeadLetter(value []byte) (ConsumerDeadLetter, error) {
	r := fieldReader{rest: value, what: "an event in the DLQ"}
	d := ConsumerDeadLetter{Event: r.consumerEvent()}
	v := r.fixed(2 * 8)
	d.DeliverCount, d.RedriveCount = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:])
	d.Reason = DeadLetterReason(r.fixed(1)[0])
	if r.err == nil && d.Reason != DeadLetterMaxDeliver && d.Reason != DeadLetterTerm {
		r.err = fmt.Errorf("decode the value of an event in the DLQ: the reason %d has no meaning", d.Reason)
	}
	d.HasLastError, d.LastError = r.optional()
	if err := r.end(); err != nil {
		return ConsumerDeadLetter{}, err
	}
	return d, nil
}

// EncodeConsumerTimeValue returns the value of a key of an event in the DLQ
// by event ID: the time at which the event moved to the DLQ, in microseconds
// since the Unix epoch.
func EncodeConsumerTimeValue(at int64) []byte {
	return appendTime(make([]byte, 0, consumerTimeValueSize), at)
}

// DecodeConsumerTimeValue reads a value that EncodeConsumerTimeValue made.
func DecodeConsumerTimeValue(value []byte) (int64, error) {
	if len(value) != consumerTimeValueSize {
		return 0, fmt.Errorf("decode the time of an event in the DLQ: the value has %d bytes, want %d", len(value), consumerTimeValueSize)
	}
	return decodeTime(value), nil
}

// EncodeConsumerHeldCount returns the value of a key of a held position:
// the number of the events that hold it.
func EncodeConsumerHeldCount(count uint64) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, consumerCountValueSize), count)
}

// DecodeConsumerHeldCount reads a value that EncodeConsumerHeldCount made.
// It fails on the count 0: a position that no event holds has no key.
func DecodeConsumerHeldCount(value []byte) (uint64, error) {
	if len(value) != consumerCountValueSize {
		return 0, fmt.Errorf("decode the count of a held position: the value has %d bytes, want %d", len(value), consumerCountValueSize)
	}
	n := binary.BigEndian.Uint64(value)
	if n == 0 {
		return 0, fmt.Errorf("decode the count of a held position: the count is 0, and a position with no event has no key")
	}
	return n, nil
}
