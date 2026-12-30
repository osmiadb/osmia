package consumerkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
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
//     delivery: prefix || mark || stamp || queued_at || enqueue_seq ||
//     event_id. The value is a ConsumerPending. ConsumerQueuePos says what
//     the place of an event in this order is.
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
//     stamp || visible_at || seq. The value is empty.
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

// IsDeadLetterIndexKey reports whether key is a consumer_state DLQ index key
// (ordered by deadline, event ID, or ordering key).
func IsDeadLetterIndexKey(key []byte) bool {
	_, _, rest, err := DecodeConsumerStatePrefix(key)
	if err != nil || len(rest) == 0 {
		return false
	}
	switch rest[0] {
	case consumerDLQMark, consumerDLQByIDMark, consumerDLQByOrdMark:
		return true
	default:
		return false
	}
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
	return binary.BigEndian.AppendUint64(keyenc.AppendInt64Of(keyenc.AppendInt64Of(key, pos.Stamp), pos.QueuedAt), uint64(pos.EnqueueSeq))
}

// DecodeConsumerPendingKey reads a key that ConsumerPendingKey made.
func DecodeConsumerPendingKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, pos ConsumerQueuePos, eventID [16]byte, err error) {
	consumerID, tenant, b, rest, err := cutBandKey(key, bandPending, 8+8+8+16, "of an event that waits for a delivery")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, ConsumerQueuePos{}, eventID, err
	}
	pos.Stamp, rest, _ = keyenc.DecodeStampKey(rest)
	pos.QueuedAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	pos.EnqueueSeq = EnqueueSeq(binary.BigEndian.Uint64(rest))
	return consumerID, tenant, b, pos, [16]byte(rest[8:]), nil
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

// ConsumerSeekSkipKey returns the key of the event of the tenant at the place
// (stamp, visibleAt, seq), which left the DLQ of the Consumer while its last
// SEEK gives events in later entries, so that the SEEK does not give it.
func ConsumerSeekSkipKey(consumerID ids.ObjectID, tenant keyspace.Tenant, stamp ids.Stamp, visibleAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := consumerKey(consumerID, tenant, consumerSeekSkipMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendPlaceSeq(key, stamp, visibleAt, seq), nil
}

// DecodeConsumerSeekSkipKey reads a key that ConsumerSeekSkipKey made.
func DecodeConsumerSeekSkipKey(key []byte) (consumerID ids.ObjectID, tenant keyspace.Tenant, stamp ids.Stamp, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	consumerID, tenant, rest, err := cutConsumerKeySize(key, consumerSeekSkipMark, 8+8+8, "of an event that a SEEK does not give")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, 0, err
	}
	stamp, visibleAt, seq, _ = keyenc.DecodePlaceSeq(rest, "of the events that a SEEK does not give")
	return consumerID, tenant, stamp, visibleAt, seq, nil
}
