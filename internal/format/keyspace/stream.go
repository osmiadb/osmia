package keyspace

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The keys of the kinds stream_event and stream_meta hold the state of the
// events of a Stream on one shard. The Stream layer keeps the bytes of the
// events at their positions, and these keys say which events the Stream
// has, which of them are visible, in which order, and how large they are.
//
// An event is visible or scheduled. A visible event has the three keys of
// the visible indexes. A scheduled event, one that is committed and not
// visible yet, has the keys of the scheduled indexes instead. When it
// becomes visible, its keys move from the scheduled indexes to the visible
// ones, and its bytes stay at their position.
//
// After its prefix, the stream ID and the tenant part, a stream_event key has
// one byte that says what it is:
//
//   - 0x00, the counts of the tenant: prefix || 0x00. The value is a
//     StreamTenantStats.
//   - 0x01, the visible events by sequence number: prefix || 0x01 || seq.
//     The value is a StreamBySeqValue.
//   - 0x02, the visible events by emitted_at: prefix || 0x02 || emitted_at ||
//     seq. The value is a StreamByEmittedAtValue.
//   - 0x03, the visible events by visible_at: prefix || 0x03 || visible_at ||
//     seq. The value is a StreamByVisibleAtValue.
//   - 0x04, the visible events of a 'WORKQUEUE' Stream that no Consumer
//     took: prefix || 0x04 || visible_at || seq. The value is empty: the key
//     of the event by visible_at with the same parts holds the event.
//   - 0x10, the scheduled events by event ID: prefix || 0x10 || event_id.
//     The value is a StreamScheduled.
//   - 0x11, the scheduled events by visible_at: prefix || 0x11 ||
//     visible_at || seq. The value is the event ID.
//   - 0x12, the scheduled events by name, for the events with a name:
//     prefix || 0x12 || name. The value is the event ID.
//   - 0x13, the scheduled events by sequence number: prefix || 0x13 || seq.
//     The value is the event ID.
//   - 0x14, the scheduled events by emitted_at: prefix || 0x14 || emitted_at
//     || seq. The value is the event ID.
//
// After its prefix, the stream ID, a stream_meta key has one byte too:
//
//   - 0x00, the counts of the shard: prefix || 0x00. The value is a
//     StreamShardStats.
//   - 0x01, the oldest visible event of each tenant with visible events:
//     prefix || 0x01 || visible_at || seq. The value is the tenant part.
//   - 0x02, the next scheduled event of each tenant with scheduled events:
//     prefix || 0x02 || visible_at || seq. The value is the tenant part.
//   - 0x03, the lowest position of a live event of each owner of positions:
//     prefix || 0x03 || pos || owner_kind, and then the consumer ID for a
//     Consumer. The value is the tenant part of the owner. The owners are the
//     tenants with events (StreamOwnerTenant), and the Consumers that hold
//     positions for a tenant (StreamOwnerConsumer). Two Consumers can hold
//     the same position, so the key of a Consumer has its ID.
//   - 0x04, the oldest event that no Consumer took of each tenant of a
//     'WORKQUEUE' Stream with such events: prefix || 0x04 || visible_at ||
//     seq. The value is the tenant part.
//
// A sequence number, a position, a consumer ID, and an event ID are 8, 8,
// 8, and 16 bytes in big endian order, and a time in microseconds since the
// Unix epoch is 8 bytes in the encoding that keeps the order of the values.
// A name has the encoding of a string, which keeps the order of the names.
// The tenant part is the tenant as a stream_event key has it. A value has
// its numbers in big endian order, its times as two's complement, each
// string as its length as an unsigned varint and its bytes, and each string
// that an event can lack, such as a name, as the byte 0, or the byte 1 and
// the string. The size of an event is the size that the limits of a Stream
// count: the bytes of its payload and of the names and the values of its
// headers.

// The bytes after the prefix of a key of the kind stream_event.
const (
	streamTenantStatsMark    byte = 0x00
	streamBySeqMark          byte = 0x01
	streamByEmittedAtMark    byte = 0x02
	streamByVisibleAtMark    byte = 0x03
	streamUnmatchedMark      byte = 0x04
	streamSchedByIDMark      byte = 0x10
	streamSchedByTimeMark    byte = 0x11
	streamSchedByNameMark    byte = 0x12
	streamSchedBySeqMark     byte = 0x13
	streamSchedByEmittedMark byte = 0x14
)

// The bytes after the prefix of a key of the kind stream_meta.
const (
	streamShardStatsMark     byte = 0x00
	streamShardAgeMark       byte = 0x01
	streamShardSchedMark     byte = 0x02
	streamShardMinPosMark    byte = 0x03
	streamShardUnmatchedMark byte = 0x04
)

// StreamOwner is an owner of the positions of a Stream on a shard, in a key
// of the lowest positions of the live events: the events of a tenant, or a
// Consumer that holds positions for a tenant. The zero value is the owner of
// the events of a tenant, StreamOwnerTenant.
type StreamOwner struct {
	consumer   bool
	consumerID uint64
}

// The bytes of the kinds of the owners.
const (
	streamOwnerTenantKind   byte = 0x01
	streamOwnerConsumerKind byte = 0x02
)

// StreamOwnerTenant is the owner of the events of a tenant, or of the events
// with no tenant.
var StreamOwnerTenant = StreamOwner{}

// StreamOwnerConsumer returns the owner of the positions that the Consumer
// consumerID holds for a tenant.
func StreamOwnerConsumer(consumerID uint64) StreamOwner {
	return StreamOwner{consumer: true, consumerID: consumerID}
}

// Consumer returns the Consumer of o, and false when o is not a Consumer.
func (o StreamOwner) Consumer() (consumerID uint64, ok bool) {
	return o.consumerID, o.consumer
}

// The sizes of the fixed values of the keys of the kinds stream_event and
// stream_meta.
const (
	streamBySeqValueSize       = 8 + 4 + 8 + 8
	streamByEmittedAtValueSize = 8 + 4 + 8
	streamEventIDValueSize     = 16
	streamTenantStatsValueSize = 10 * 8
	streamShardStatsValueSize  = 6 * 8
)

// streamEventKey returns the prefix of the keys of the kind stream_event of
// the stream and the tenant, with mark after it.
func streamEventKey(streamID uint64, tenant Tenant, mark byte) ([]byte, error) {
	prefix, err := StreamEventPrefix(streamID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

// StreamTenantKeys gives the keys and the ranges of the events of a stream
// for one tenant. It encodes the prefix of the tenant once, so a caller that
// needs several of them does not encode the tenant for each.
type StreamTenantKeys struct {
	prefix []byte
}

// NewStreamTenantKeys returns the StreamTenantKeys of the stream and the
// tenant. It fails when the tenant ID has the byte that ends a tenant ID in
// a key.
func NewStreamTenantKeys(streamID uint64, tenant Tenant) (StreamTenantKeys, error) {
	prefix, err := StreamEventPrefix(streamID, tenant)
	if err != nil {
		return StreamTenantKeys{}, err
	}
	return StreamTenantKeys{prefix: prefix}, nil
}

func (k StreamTenantKeys) span(mark byte) Span { return markSpan(k.prefix, mark, mark+1) }

// Span returns the range of all the keys of the tenant (StreamEventSpan of
// the scope of the tenant).
func (k StreamTenantKeys) Span() Span { return prefixSpan(k.prefix) }

// StatsKey returns the key of the counts of the tenant
// (StreamTenantStatsKey).
func (k StreamTenantKeys) StatsKey() []byte { return markKey(k.prefix, streamTenantStatsMark) }

// BySeqSpan, ByVisibleAtSpan, SchedByTimeSpan, SchedBySeqSpan, and
// UnmatchedSpan return the ranges of StreamBySeqSpan,
// StreamByVisibleAtSpan, StreamSchedByTimeSpan, StreamSchedBySeqSpan, and
// StreamUnmatchedSpan.
func (k StreamTenantKeys) BySeqSpan() Span       { return k.span(streamBySeqMark) }
func (k StreamTenantKeys) ByVisibleAtSpan() Span { return k.span(streamByVisibleAtMark) }
func (k StreamTenantKeys) SchedByTimeSpan() Span { return k.span(streamSchedByTimeMark) }
func (k StreamTenantKeys) SchedBySeqSpan() Span  { return k.span(streamSchedBySeqMark) }
func (k StreamTenantKeys) UnmatchedSpan() Span   { return k.span(streamUnmatchedMark) }

// streamEventSpan returns the range of the keys of the kind stream_event of
// the stream and the tenant with mark after their prefix.
func streamEventSpan(streamID uint64, tenant Tenant, mark byte) (Span, error) {
	key, err := streamEventKey(streamID, tenant, mark)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// cutStreamEventKey reads the stream ID and the tenant of a key of the kind
// stream_event, and checks that mark follows them. rest is the bytes after
// mark.
func cutStreamEventKey(key []byte, mark byte, what string) (streamID uint64, tenant Tenant, rest []byte, err error) {
	streamID, tenant, rest, err = DecodeStreamEventPrefix(key)
	if err != nil {
		return 0, Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, Tenant{}, nil, fmt.Errorf("decode a stream_event key: the key is not a key %s", what)
	}
	return streamID, tenant, rest[1:], nil
}

// cutStreamMetaKey reads the stream ID of a key of the kind stream_meta, and
// checks that mark follows it and that size bytes follow mark.
func cutStreamMetaKey(key []byte, mark byte, size int, what string) (streamID uint64, rest []byte, err error) {
	streamID, rest, err = DecodeStreamMetaPrefix(key)
	if err != nil {
		return 0, nil, err
	}
	if len(rest) != 1+size || rest[0] != mark {
		return 0, nil, fmt.Errorf("decode a stream_meta key: the key is not a key %s", what)
	}
	return streamID, rest[1:], nil
}

// appendTimeSeq appends a time and a sequence number, as the keys by time
// have them.
func appendTimeSeq(key []byte, at int64, seq uint64) []byte {
	return binary.BigEndian.AppendUint64(keyenc.AppendInt64(key, at), seq)
}

// decodeTimeSeq reads the bytes that appendTimeSeq appended, which are all
// of rest.
func decodeTimeSeq(rest []byte, what string) (at int64, seq uint64, err error) {
	if len(rest) != 16 {
		return 0, 0, fmt.Errorf("decode a stream key: the key has %d bytes after the mark %s, want 16", len(rest), what)
	}
	at, rest, _ = keyenc.DecodeInt64(rest)
	return at, binary.BigEndian.Uint64(rest), nil
}

// StreamTenantStatsKey returns the key of the counts of the events of the
// stream and the tenant. It fails when the tenant ID has the byte that ends a
// tenant ID in a key, as each key of the kind stream_event does.
func StreamTenantStatsKey(streamID uint64, tenant Tenant) ([]byte, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return nil, err
	}
	return k.StatsKey(), nil
}

// DecodeStreamTenantStatsKey reads a key that StreamTenantStatsKey made. It
// fails when the key is not such a key.
func DecodeStreamTenantStatsKey(key []byte) (streamID uint64, tenant Tenant, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamTenantStatsMark, "of the counts of a tenant")
	if err != nil {
		return 0, Tenant{}, err
	}
	if len(rest) != 0 {
		return 0, Tenant{}, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the counts of a tenant", len(rest))
	}
	return streamID, tenant, nil
}

// StreamBySeqKey returns the key of the visible event of the stream and the
// tenant with the sequence number seq.
func StreamBySeqKey(streamID uint64, tenant Tenant, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamBySeqMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, seq), nil
}

// DecodeStreamBySeqKey reads a key that StreamBySeqKey made. It fails when
// the key is not such a key, or has bytes after the sequence number.
func DecodeStreamBySeqKey(key []byte) (streamID uint64, tenant Tenant, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamBySeqMark, "of a visible event by sequence number")
	if err != nil {
		return 0, Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, Tenant{}, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the visible events by sequence number, want 8", len(rest))
	}
	return streamID, tenant, binary.BigEndian.Uint64(rest), nil
}

// StreamBySeqSpan returns the range of the keys of the visible events of the
// stream and the tenant by sequence number.
func StreamBySeqSpan(streamID uint64, tenant Tenant) (Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.BySeqSpan(), nil
}

// StreamByEmittedAtKey returns the key of the visible event of the stream and
// the tenant that was emitted at emittedAt, in microseconds since the Unix
// epoch, with the sequence number seq.
func StreamByEmittedAtKey(streamID uint64, tenant Tenant, emittedAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamByEmittedAtMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, emittedAt, seq), nil
}

// DecodeStreamByEmittedAtKey reads a key that StreamByEmittedAtKey made.
func DecodeStreamByEmittedAtKey(key []byte) (streamID uint64, tenant Tenant, emittedAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamByEmittedAtMark, "of a visible event by emitted_at")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	emittedAt, seq, err = decodeTimeSeq(rest, "of the visible events by emitted_at")
	return streamID, tenant, emittedAt, seq, err
}

// StreamByEmittedAtSpan returns the range of the keys of the visible events
// of the stream and the tenant by emitted_at.
func StreamByEmittedAtSpan(streamID uint64, tenant Tenant) (Span, error) {
	return streamEventSpan(streamID, tenant, streamByEmittedAtMark)
}

// StreamByVisibleAtKey returns the key of the visible event of the stream and
// the tenant that became visible at visibleAt, in microseconds since the
// Unix epoch, with the sequence number seq.
func StreamByVisibleAtKey(streamID uint64, tenant Tenant, visibleAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamByVisibleAtMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, visibleAt, seq), nil
}

// DecodeStreamByVisibleAtKey reads a key that StreamByVisibleAtKey made.
func DecodeStreamByVisibleAtKey(key []byte) (streamID uint64, tenant Tenant, visibleAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamByVisibleAtMark, "of a visible event by visible_at")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the visible events by visible_at")
	return streamID, tenant, visibleAt, seq, err
}

// StreamByVisibleAtSpan returns the range of the keys of the visible events
// of the stream and the tenant by visible_at.
func StreamByVisibleAtSpan(streamID uint64, tenant Tenant) (Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.ByVisibleAtSpan(), nil
}

// StreamSchedByIDKey returns the key of the scheduled event of the stream and
// the tenant with the event ID eventID.
func StreamSchedByIDKey(streamID uint64, tenant Tenant, eventID [16]byte) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByIDMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeStreamSchedByIDKey reads a key that StreamSchedByIDKey made.
func DecodeStreamSchedByIDKey(key []byte) (streamID uint64, tenant Tenant, eventID [16]byte, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByIDMark, "of a scheduled event by event ID")
	if err != nil {
		return 0, Tenant{}, eventID, err
	}
	if len(rest) != 16 {
		return 0, Tenant{}, eventID, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the scheduled events by event ID, want 16", len(rest))
	}
	return streamID, tenant, [16]byte(rest), nil
}

// StreamSchedByTimeKey returns the key of the scheduled event of the stream
// and the tenant with the sequence number seq that becomes visible at
// visibleAt, in microseconds since the Unix epoch.
func StreamSchedByTimeKey(streamID uint64, tenant Tenant, visibleAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByTimeMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, visibleAt, seq), nil
}

// DecodeStreamSchedByTimeKey reads a key that StreamSchedByTimeKey made.
func DecodeStreamSchedByTimeKey(key []byte) (streamID uint64, tenant Tenant, visibleAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByTimeMark, "of a scheduled event by visible_at")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the scheduled events by visible_at")
	return streamID, tenant, visibleAt, seq, err
}

// StreamSchedByTimeSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by visible_at.
func StreamSchedByTimeSpan(streamID uint64, tenant Tenant) (Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.SchedByTimeSpan(), nil
}

// StreamSchedByNameKey returns the key of the scheduled event of the stream
// and the tenant with the name name.
func StreamSchedByNameKey(streamID uint64, tenant Tenant, name string) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByNameMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendString(key, name), nil
}

// DecodeStreamSchedByNameKey reads a key that StreamSchedByNameKey made.
func DecodeStreamSchedByNameKey(key []byte) (streamID uint64, tenant Tenant, name string, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByNameMark, "of a scheduled event by name")
	if err != nil {
		return 0, Tenant{}, "", err
	}
	name, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, Tenant{}, "", err
	}
	if len(rest) != 0 {
		return 0, Tenant{}, "", fmt.Errorf("decode a stream_event key: the key has %d bytes after the name of a scheduled event", len(rest))
	}
	return streamID, tenant, name, nil
}

// StreamSchedByNameSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by name.
func StreamSchedByNameSpan(streamID uint64, tenant Tenant) (Span, error) {
	return streamEventSpan(streamID, tenant, streamSchedByNameMark)
}

// StreamSchedBySeqKey returns the key of the scheduled event of the stream
// and the tenant with the sequence number seq.
func StreamSchedBySeqKey(streamID uint64, tenant Tenant, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedBySeqMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, seq), nil
}

// DecodeStreamSchedBySeqKey reads a key that StreamSchedBySeqKey made.
func DecodeStreamSchedBySeqKey(key []byte) (streamID uint64, tenant Tenant, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedBySeqMark, "of a scheduled event by sequence number")
	if err != nil {
		return 0, Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, Tenant{}, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the scheduled events by sequence number, want 8", len(rest))
	}
	return streamID, tenant, binary.BigEndian.Uint64(rest), nil
}

// StreamSchedBySeqSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by sequence number.
func StreamSchedBySeqSpan(streamID uint64, tenant Tenant) (Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.SchedBySeqSpan(), nil
}

// StreamSchedByEmittedAtKey returns the key of the scheduled event of the
// stream and the tenant that was emitted at emittedAt, in microseconds since
// the Unix epoch, with the sequence number seq.
func StreamSchedByEmittedAtKey(streamID uint64, tenant Tenant, emittedAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByEmittedMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, emittedAt, seq), nil
}

// DecodeStreamSchedByEmittedAtKey reads a key that StreamSchedByEmittedAtKey
// made.
func DecodeStreamSchedByEmittedAtKey(key []byte) (streamID uint64, tenant Tenant, emittedAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByEmittedMark, "of a scheduled event by emitted_at")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	emittedAt, seq, err = decodeTimeSeq(rest, "of the scheduled events by emitted_at")
	return streamID, tenant, emittedAt, seq, err
}

// StreamSchedByEmittedAtSpan returns the range of the keys of the scheduled
// events of the stream and the tenant by emitted_at.
func StreamSchedByEmittedAtSpan(streamID uint64, tenant Tenant) (Span, error) {
	return streamEventSpan(streamID, tenant, streamSchedByEmittedMark)
}

// StreamShardStatsKey returns the key of the counts of the events of the
// stream on the shard.
func StreamShardStatsKey(streamID uint64) []byte {
	return append(StreamMetaPrefix(streamID), streamShardStatsMark)
}

// StreamShardAgeKey returns the key of the oldest visible event of a tenant
// of the stream, which became visible at visibleAt, in microseconds since the
// Unix epoch, and has the sequence number seq.
func StreamShardAgeKey(streamID uint64, visibleAt int64, seq uint64) []byte {
	return appendTimeSeq(append(StreamMetaPrefix(streamID), streamShardAgeMark), visibleAt, seq)
}

// DecodeStreamShardAgeKey reads a key that StreamShardAgeKey made.
func DecodeStreamShardAgeKey(key []byte) (streamID uint64, visibleAt int64, seq uint64, err error) {
	streamID, rest, err := cutStreamMetaKey(key, streamShardAgeMark, 16, "of the oldest visible event of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the oldest visible events")
	return streamID, visibleAt, seq, err
}

// StreamShardAgeSpan returns the range of the keys of the oldest visible
// events of the tenants of the stream.
func StreamShardAgeSpan(streamID uint64) Span {
	return prefixSpan(append(StreamMetaPrefix(streamID), streamShardAgeMark))
}

// StreamShardSchedKey returns the key of the next scheduled event of a
// tenant of the stream, which becomes visible at visibleAt, in microseconds
// since the Unix epoch, and has the sequence number seq.
func StreamShardSchedKey(streamID uint64, visibleAt int64, seq uint64) []byte {
	return appendTimeSeq(append(StreamMetaPrefix(streamID), streamShardSchedMark), visibleAt, seq)
}

// DecodeStreamShardSchedKey reads a key that StreamShardSchedKey made.
func DecodeStreamShardSchedKey(key []byte) (streamID uint64, visibleAt int64, seq uint64, err error) {
	streamID, rest, err := cutStreamMetaKey(key, streamShardSchedMark, 16, "of the next scheduled event of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the next scheduled events")
	return streamID, visibleAt, seq, err
}

// StreamShardSchedSpan returns the range of the keys of the next scheduled
// events of the tenants of the stream.
func StreamShardSchedSpan(streamID uint64) Span {
	return prefixSpan(append(StreamMetaPrefix(streamID), streamShardSchedMark))
}

// StreamShardMinPosKey returns the key of the lowest position pos of a live
// event of the owner of positions of the stream.
func StreamShardMinPosKey(streamID uint64, pos uint64, owner StreamOwner) []byte {
	key := binary.BigEndian.AppendUint64(append(StreamMetaPrefix(streamID), streamShardMinPosMark), pos)
	if owner.consumer {
		return binary.BigEndian.AppendUint64(append(key, streamOwnerConsumerKind), owner.consumerID)
	}
	return append(key, streamOwnerTenantKind)
}

// DecodeStreamShardMinPosKey reads a key that StreamShardMinPosKey made. It
// fails on an owner kind that it does not know.
func DecodeStreamShardMinPosKey(key []byte) (streamID uint64, pos uint64, owner StreamOwner, err error) {
	streamID, rest, err := DecodeStreamMetaPrefix(key)
	if err != nil {
		return 0, 0, StreamOwner{}, err
	}
	const what = "decode a stream_meta key of the lowest position of the live events of an owner"
	if len(rest) < 1+8+1 || rest[0] != streamShardMinPosMark {
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the key is not such a key", what)
	}
	pos, rest = binary.BigEndian.Uint64(rest[1:]), rest[9:]
	switch kind := rest[0]; {
	case kind == streamOwnerTenantKind && len(rest) == 1:
		return streamID, pos, StreamOwnerTenant, nil
	case kind == streamOwnerConsumerKind && len(rest) == 9:
		return streamID, pos, StreamOwnerConsumer(binary.BigEndian.Uint64(rest[1:])), nil
	case kind == streamOwnerTenantKind || kind == streamOwnerConsumerKind:
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the owner of the kind %d has %d bytes after its kind", what, kind, len(rest)-1)
	default:
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the owner has the kind %d, which has no meaning", what, kind)
	}
}

// StreamShardMinPosSpan returns the range of the keys of the lowest positions
// of the live events of the owners of positions of the stream.
func StreamShardMinPosSpan(streamID uint64) Span {
	return prefixSpan(append(StreamMetaPrefix(streamID), streamShardMinPosMark))
}

// StreamUnmatchedKey returns the key of the visible event of a 'WORKQUEUE'
// stream and the tenant that no Consumer took, which became visible at
// visibleAt, in microseconds since the Unix epoch, and has the sequence
// number seq.
func StreamUnmatchedKey(streamID uint64, tenant Tenant, visibleAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamUnmatchedMark)
	if err != nil {
		return nil, err
	}
	return appendTimeSeq(key, visibleAt, seq), nil
}

// DecodeStreamUnmatchedKey reads a key that StreamUnmatchedKey made.
func DecodeStreamUnmatchedKey(key []byte) (streamID uint64, tenant Tenant, visibleAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamUnmatchedMark, "of a visible event that no Consumer took")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the visible events that no Consumer took")
	return streamID, tenant, visibleAt, seq, err
}

// StreamUnmatchedSpan returns the range of the keys of the visible events of
// the stream and the tenant that no Consumer took.
func StreamUnmatchedSpan(streamID uint64, tenant Tenant) (Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return Span{}, err
	}
	return k.UnmatchedSpan(), nil
}

// StreamShardUnmatchedKey returns the key of the oldest event that no
// Consumer took of a tenant of the stream, which became visible at
// visibleAt, in microseconds since the Unix epoch, and has the sequence
// number seq.
func StreamShardUnmatchedKey(streamID uint64, visibleAt int64, seq uint64) []byte {
	return appendTimeSeq(append(StreamMetaPrefix(streamID), streamShardUnmatchedMark), visibleAt, seq)
}

// DecodeStreamShardUnmatchedKey reads a key that StreamShardUnmatchedKey
// made.
func DecodeStreamShardUnmatchedKey(key []byte) (streamID uint64, visibleAt int64, seq uint64, err error) {
	streamID, rest, err := cutStreamMetaKey(key, streamShardUnmatchedMark, 16, "of the oldest event that no Consumer took of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	visibleAt, seq, err = decodeTimeSeq(rest, "of the oldest events that no Consumer took")
	return streamID, visibleAt, seq, err
}

// StreamShardUnmatchedSpan returns the range of the keys of the oldest
// events that no Consumer took of the tenants of the stream.
func StreamShardUnmatchedSpan(streamID uint64) Span {
	return prefixSpan(append(StreamMetaPrefix(streamID), streamShardUnmatchedMark))
}

// EncodeStreamTenantPart returns the tenant part of the tenant, as a
// stream_event key has it: the value of a key of the oldest visible event,
// of the next scheduled event, of the lowest position of an owner, and of
// the oldest event that no Consumer took of a tenant. It
// fails when the tenant ID has the byte that ends a tenant ID in a key.
func EncodeStreamTenantPart(tenant Tenant) ([]byte, error) {
	v, err := appendTenant(nil, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode the value of a key of the kind %s: %w", keys.StreamMeta.Name(), err)
	}
	return v, nil
}

// DecodeStreamTenantPart reads a value that EncodeStreamTenantPart made.
func DecodeStreamTenantPart(value []byte) (Tenant, error) {
	tenant, rest, err := decodeTenant(value)
	if err != nil {
		return Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: %w", keys.StreamMeta.Name(), err)
	}
	if len(rest) != 0 {
		return Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: the value has %d bytes after the tenant", keys.StreamMeta.Name(), len(rest))
	}
	return tenant, nil
}

// StreamEventRef is where an event is, and how large it is.
type StreamEventRef struct {
	// Pos is the position of the event in the Stream layer.
	Pos uint64
	// Size is the size of the event that the limits of the Stream count.
	Size uint32
}

func appendRef(v []byte, r StreamEventRef) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(v, r.Pos), r.Size)
}

func decodeRef(v []byte) StreamEventRef {
	return StreamEventRef{Pos: binary.BigEndian.Uint64(v), Size: binary.BigEndian.Uint32(v[8:])}
}

func appendTime(v []byte, at int64) []byte { return binary.BigEndian.AppendUint64(v, uint64(at)) }

func decodeTime(v []byte) int64 { return int64(binary.BigEndian.Uint64(v)) }

// StreamBySeqValue is the value of a key of a visible event by sequence
// number.
type StreamBySeqValue struct {
	StreamEventRef
	// EmittedAt is the commit time of the event, and VisibleAt the time from
	// which it is visible, in microseconds since the Unix epoch.
	EmittedAt int64
	VisibleAt int64
}

// EncodeStreamBySeqValue returns the value of a key of a visible event by
// sequence number.
func EncodeStreamBySeqValue(v StreamBySeqValue) []byte {
	out := appendRef(make([]byte, 0, streamBySeqValueSize), v.StreamEventRef)
	return appendTime(appendTime(out, v.EmittedAt), v.VisibleAt)
}

// DecodeStreamBySeqValue reads a value that EncodeStreamBySeqValue made.
func DecodeStreamBySeqValue(value []byte) (StreamBySeqValue, error) {
	if len(value) != streamBySeqValueSize {
		return StreamBySeqValue{}, fmt.Errorf("decode the value of a visible event by sequence number: it has %d bytes, want %d", len(value), streamBySeqValueSize)
	}
	return StreamBySeqValue{StreamEventRef: decodeRef(value), EmittedAt: decodeTime(value[12:]), VisibleAt: decodeTime(value[20:])}, nil
}

// StreamByEmittedAtValue is the value of a key of a visible event by
// emitted_at.
type StreamByEmittedAtValue struct {
	StreamEventRef
	// VisibleAt is the time from which the event is visible, in
	// microseconds since the Unix epoch.
	VisibleAt int64
}

// EncodeStreamByEmittedAtValue returns the value of a key of a visible event
// by emitted_at.
func EncodeStreamByEmittedAtValue(v StreamByEmittedAtValue) []byte {
	return appendTime(appendRef(make([]byte, 0, streamByEmittedAtValueSize), v.StreamEventRef), v.VisibleAt)
}

// DecodeStreamByEmittedAtValue reads a value that
// EncodeStreamByEmittedAtValue made.
func DecodeStreamByEmittedAtValue(value []byte) (StreamByEmittedAtValue, error) {
	if len(value) != streamByEmittedAtValueSize {
		return StreamByEmittedAtValue{}, fmt.Errorf("decode the value of a visible event by emitted_at: it has %d bytes, want %d", len(value), streamByEmittedAtValueSize)
	}
	return StreamByEmittedAtValue{StreamEventRef: decodeRef(value), VisibleAt: decodeTime(value[12:])}, nil
}

// StreamByVisibleAtValue is the value of a key of a visible event by
// visible_at: what the order of the events as they became visible needs
// without the bytes of the event.
type StreamByVisibleAtValue struct {
	StreamEventRef
	// EmittedAt is the commit time of the event, in microseconds since the
	// Unix epoch.
	EmittedAt int64
	EventID   [16]byte
	Type      string
	// HasOrderingKey says whether the event has an ordering key, and
	// OrderingKey is the key when it has one.
	HasOrderingKey bool
	OrderingKey    string
}

// EncodeStreamByVisibleAtValue returns the value of a key of a visible event
// by visible_at.
func EncodeStreamByVisibleAtValue(v StreamByVisibleAtValue) []byte {
	out := make([]byte, 0, 8+4+8+16+2*binary.MaxVarintLen64+1+len(v.Type)+len(v.OrderingKey))
	out = appendTime(appendRef(out, v.StreamEventRef), v.EmittedAt)
	out = append(out, v.EventID[:]...)
	out = appendField(out, v.Type)
	return appendOptional(out, v.HasOrderingKey, v.OrderingKey)
}

// DecodeStreamByVisibleAtValue reads a value that
// EncodeStreamByVisibleAtValue made.
func DecodeStreamByVisibleAtValue(value []byte) (StreamByVisibleAtValue, error) {
	const fixed = 8 + 4 + 8 + 16
	if len(value) < fixed {
		return StreamByVisibleAtValue{}, fmt.Errorf("decode the value of a visible event by visible_at: it has %d bytes, want at least %d", len(value), fixed)
	}
	v := StreamByVisibleAtValue{StreamEventRef: decodeRef(value), EmittedAt: decodeTime(value[12:]), EventID: [16]byte(value[20:fixed])}
	r := fieldReader{rest: value[fixed:], what: "a visible event by visible_at"}
	v.Type = r.field()
	v.HasOrderingKey, v.OrderingKey = r.optional()
	return v, r.end()
}

// StreamScheduled is the value of a key of a scheduled event by event ID:
// all that the event needs to become visible, to be canceled, and to be
// read as a scheduled event, without the bytes of the event.
type StreamScheduled struct {
	StreamEventRef
	Seq uint64
	// EmittedAt is the commit time of the event, and VisibleAt the time at
	// which it becomes visible, in microseconds since the Unix epoch.
	EmittedAt int64
	VisibleAt int64
	// AfterMicros is the period of VISIBLE AFTER, more than 0, or 0 for an
	// event of VISIBLE AT.
	AfterMicros int64
	// Token is the token of the receipt of the event.
	Token uint64
	// HasName says whether the event has a name, and Name is its name when
	// it has one.
	HasName bool
	Name    string
	Type    string
	// HasOrderingKey says whether the event has an ordering key, and
	// OrderingKey is the key when it has one.
	HasOrderingKey bool
	OrderingKey    string
}

// EncodeStreamScheduled returns the value of a key of a scheduled event by
// event ID.
func EncodeStreamScheduled(v StreamScheduled) []byte {
	out := make([]byte, 0, 8+4+5*8+3*binary.MaxVarintLen64+2+len(v.Name)+len(v.Type)+len(v.OrderingKey))
	out = binary.BigEndian.AppendUint64(appendRef(out, v.StreamEventRef), v.Seq)
	out = appendTime(appendTime(appendTime(out, v.EmittedAt), v.VisibleAt), v.AfterMicros)
	out = binary.BigEndian.AppendUint64(out, v.Token)
	out = appendOptional(out, v.HasName, v.Name)
	out = appendField(out, v.Type)
	return appendOptional(out, v.HasOrderingKey, v.OrderingKey)
}

// DecodeStreamScheduled reads a value that EncodeStreamScheduled made.
func DecodeStreamScheduled(value []byte) (StreamScheduled, error) {
	const fixed = 8 + 4 + 5*8
	if len(value) < fixed {
		return StreamScheduled{}, fmt.Errorf("decode the value of a scheduled event by event ID: it has %d bytes, want at least %d", len(value), fixed)
	}
	v := StreamScheduled{
		StreamEventRef: decodeRef(value),
		Seq:            binary.BigEndian.Uint64(value[12:]),
		EmittedAt:      decodeTime(value[20:]),
		VisibleAt:      decodeTime(value[28:]),
		AfterMicros:    decodeTime(value[36:]),
		Token:          binary.BigEndian.Uint64(value[44:]),
	}
	r := fieldReader{rest: value[fixed:], what: "a scheduled event by event ID"}
	v.HasName, v.Name = r.optional()
	v.Type = r.field()
	v.HasOrderingKey, v.OrderingKey = r.optional()
	return v, r.end()
}

// EncodeStreamEventIDValue returns the value of a key that names an event
// by its event ID: a key of a scheduled event by name, by sequence number,
// or by emitted_at, and a key of the ordering key that a Consumer holds.
func EncodeStreamEventIDValue(eventID [16]byte) []byte {
	return append(make([]byte, 0, streamEventIDValueSize), eventID[:]...)
}

// DecodeStreamEventIDValue reads a value that EncodeStreamEventIDValue made.
func DecodeStreamEventIDValue(value []byte) ([16]byte, error) {
	if len(value) != streamEventIDValueSize {
		return [16]byte{}, fmt.Errorf("decode the event ID of an event: the value has %d bytes, want %d", len(value), streamEventIDValueSize)
	}
	return [16]byte(value), nil
}

// appendField appends the length of s as an unsigned varint, and s.
func appendField(v []byte, s string) []byte {
	return append(binary.AppendUvarint(v, uint64(len(s))), s...)
}

// appendOptional appends the byte 1 and the field s when has is true, and the
// byte 0 alone otherwise.
func appendOptional(v []byte, has bool, s string) []byte {
	if !has {
		return append(v, 0)
	}
	return appendField(append(v, 1), s)
}

// fieldReader reads the fields that appendField and appendOptional
// appended. It keeps the first error, and gives empty fields after it.
type fieldReader struct {
	rest []byte
	what string
	err  error
}

func (r *fieldReader) field() string {
	if r.err != nil {
		return ""
	}
	n, size := binary.Uvarint(r.rest)
	if size <= 0 || (size > 1 && r.rest[size-1] == 0) || n > uint64(len(r.rest)-size) {
		r.err = fmt.Errorf("decode the value of %s: a string field has an invalid length", r.what)
		return ""
	}
	s := string(r.rest[size : size+int(n)])
	r.rest = r.rest[size+int(n):]
	return s
}

func (r *fieldReader) optional() (bool, string) {
	if r.err != nil {
		return false, ""
	}
	if len(r.rest) == 0 || r.rest[0] > 1 {
		r.err = fmt.Errorf("decode the value of %s: an optional field has no flag of 0 or 1", r.what)
		return false, ""
	}
	has := r.rest[0] == 1
	r.rest = r.rest[1:]
	if !has {
		return false, ""
	}
	return true, r.field()
}

func (r *fieldReader) end() error {
	if r.err == nil && len(r.rest) != 0 {
		r.err = fmt.Errorf("decode the value of %s: it has %d bytes after its last field", r.what, len(r.rest))
	}
	return r.err
}

// StreamTenantStats is the value of the key of the counts of the events of a
// tenant. A tenant with no event, visible or scheduled, has no such key.
type StreamTenantStats struct {
	// VisibleCount is the number of the visible events, and VisibleBytes the
	// sum of their sizes.
	VisibleCount uint64
	VisibleBytes uint64
	// OldestVisibleAt, in microseconds since the Unix epoch, and
	// OldestVisibleSeq are the visible_at and the sequence number of the
	// oldest visible event: the parts of the key of the tenant among the
	// oldest visible events of the tenants of the stream. They are 0 when
	// VisibleCount is 0.
	OldestVisibleAt  int64
	OldestVisibleSeq uint64
	// ScheduledCount is the number of the scheduled events, and
	// ScheduledBytes the sum of their sizes.
	ScheduledCount uint64
	ScheduledBytes uint64
	// NextScheduledAt, in microseconds since the Unix epoch, and
	// NextScheduledSeq are the visible_at and the sequence number of the
	// next scheduled event, the first in the order of visible_at and then of
	// seq: the parts of the key of the tenant among the next scheduled
	// events of the tenants of the stream. They are 0 when ScheduledCount is
	// 0.
	NextScheduledAt  int64
	NextScheduledSeq uint64
	// MinLivePos is the lowest position of an event of the tenant, visible
	// or scheduled: the part of the key of the tenant among the lowest
	// positions of the live events of the stream.
	MinLivePos uint64
	// UnmatchedCount is the number of the visible events of a 'WORKQUEUE'
	// stream that no Consumer took, of the VisibleCount events.
	UnmatchedCount uint64
}

// Events returns the number of the events of s, visible and scheduled, and
// the sum of their sizes.
func (s StreamTenantStats) Events() (count, bytes uint64) {
	return s.VisibleCount + s.ScheduledCount, s.VisibleBytes + s.ScheduledBytes
}

// EncodeStreamTenantStats returns the value of the key of the counts of a
// tenant.
func EncodeStreamTenantStats(s StreamTenantStats) []byte {
	v := make([]byte, 0, streamTenantStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.VisibleCount)
	v = binary.BigEndian.AppendUint64(v, s.VisibleBytes)
	v = appendTime(v, s.OldestVisibleAt)
	v = binary.BigEndian.AppendUint64(v, s.OldestVisibleSeq)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledCount)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledBytes)
	v = appendTime(v, s.NextScheduledAt)
	v = binary.BigEndian.AppendUint64(v, s.NextScheduledSeq)
	v = binary.BigEndian.AppendUint64(v, s.MinLivePos)
	return binary.BigEndian.AppendUint64(v, s.UnmatchedCount)
}

// DecodeStreamTenantStats reads a value that EncodeStreamTenantStats made.
func DecodeStreamTenantStats(value []byte) (StreamTenantStats, error) {
	if len(value) != streamTenantStatsValueSize {
		return StreamTenantStats{}, fmt.Errorf("decode the counts of the events of a tenant: the value has %d bytes, want %d", len(value), streamTenantStatsValueSize)
	}
	return StreamTenantStats{
		VisibleCount:     binary.BigEndian.Uint64(value),
		VisibleBytes:     binary.BigEndian.Uint64(value[8:]),
		OldestVisibleAt:  decodeTime(value[16:]),
		OldestVisibleSeq: binary.BigEndian.Uint64(value[24:]),
		ScheduledCount:   binary.BigEndian.Uint64(value[32:]),
		ScheduledBytes:   binary.BigEndian.Uint64(value[40:]),
		NextScheduledAt:  decodeTime(value[48:]),
		NextScheduledSeq: binary.BigEndian.Uint64(value[56:]),
		MinLivePos:       binary.BigEndian.Uint64(value[64:]),
		UnmatchedCount:   binary.BigEndian.Uint64(value[72:]),
	}, nil
}

// StreamShardStats is the value of the key of the counts of the events of a
// stream on a shard.
type StreamShardStats struct {
	// NextSeq is the sequence number that the next event gets, at least 1.
	// A stream with no such key on the shard gives its first event 1.
	NextSeq uint64
	// VisibleCount is the number of the visible events, and VisibleBytes the
	// sum of their sizes.
	VisibleCount uint64
	VisibleBytes uint64
	// ScheduledCount is the number of the scheduled events, and
	// ScheduledBytes the sum of their sizes.
	ScheduledCount uint64
	ScheduledBytes uint64
	// UnmatchedCount is the number of the visible events of a 'WORKQUEUE'
	// stream that no Consumer took, of the VisibleCount events.
	UnmatchedCount uint64
}

// Events returns the number of the events of s, visible and scheduled, and
// the sum of their sizes.
func (s StreamShardStats) Events() (count, bytes uint64) {
	return s.VisibleCount + s.ScheduledCount, s.VisibleBytes + s.ScheduledBytes
}

// EncodeStreamShardStats returns the value of the key of the counts of a
// stream on a shard.
func EncodeStreamShardStats(s StreamShardStats) []byte {
	v := make([]byte, 0, streamShardStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.NextSeq)
	v = binary.BigEndian.AppendUint64(v, s.VisibleCount)
	v = binary.BigEndian.AppendUint64(v, s.VisibleBytes)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledCount)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledBytes)
	return binary.BigEndian.AppendUint64(v, s.UnmatchedCount)
}

// DecodeStreamShardStats reads a value that EncodeStreamShardStats made.
func DecodeStreamShardStats(value []byte) (StreamShardStats, error) {
	if len(value) != streamShardStatsValueSize {
		return StreamShardStats{}, fmt.Errorf("decode the counts of the events of a stream on a shard: the value has %d bytes, want %d", len(value), streamShardStatsValueSize)
	}
	return StreamShardStats{
		NextSeq:        binary.BigEndian.Uint64(value),
		VisibleCount:   binary.BigEndian.Uint64(value[8:]),
		VisibleBytes:   binary.BigEndian.Uint64(value[16:]),
		ScheduledCount: binary.BigEndian.Uint64(value[24:]),
		ScheduledBytes: binary.BigEndian.Uint64(value[32:]),
		UnmatchedCount: binary.BigEndian.Uint64(value[40:]),
	}, nil
}
