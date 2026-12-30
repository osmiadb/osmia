package streamkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"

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
//   - 0x03, the visible events by place: prefix || 0x03 || stamp ||
//     visible_at || seq. The value is a StreamByVisibleAtValue.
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
//   - 0x04, the cursor and follow-up flag of a pending scattered position
//     retirement pass: prefix || 0x04. The value is a DiffPending.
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
	streamSchedByIDMark      byte = 0x10
	streamSchedByTimeMark    byte = 0x11
	streamSchedByNameMark    byte = 0x12
	streamSchedBySeqMark     byte = 0x13
	streamSchedByEmittedMark byte = 0x14
)

// The bytes after the prefix of a key of the kind stream_meta.
const (
	streamShardStatsMark       byte = 0x00
	streamShardAgeMark         byte = 0x01
	streamShardSchedMark       byte = 0x02
	streamShardMinPosMark      byte = 0x03
	streamShardDiffPendingMark byte = 0x04
)

// StreamOwner is an owner of the positions of a Stream on a shard, in a key
// of the lowest positions of the live events: the events of a tenant, or a
// Consumer that holds positions for a tenant. The zero value is the owner of
// the events of a tenant, StreamOwnerTenant.
type StreamOwner struct {
	consumer   bool
	consumerID ids.ObjectID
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
func StreamOwnerConsumer(consumerID ids.ObjectID) StreamOwner {
	return StreamOwner{consumer: true, consumerID: consumerID}
}

// Consumer returns the Consumer of o, and false when o is not a Consumer.
func (o StreamOwner) Consumer() (consumerID ids.ObjectID, ok bool) {
	return o.consumerID, o.consumer
}

// The sizes of the fixed values of the keys of the kinds stream_event and
// stream_meta.
const (
	streamBySeqValueSize       = 8 + 4 + 8 + 8 + 8
	streamByEmittedAtValueSize = 8 + 4 + 8
	StreamEventIDValueSize     = 16
	StreamTenantStatsValueSize = 10 * 8
	StreamShardStatsValueSize  = 5 * 8
)

// streamEventKey returns the prefix of the keys of the kind stream_event of
// the stream and the tenant, with mark after it.
func streamEventKey(streamID ids.ObjectID, tenant keyspace.Tenant, mark byte) ([]byte, error) {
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
func NewStreamTenantKeys(streamID ids.ObjectID, tenant keyspace.Tenant) (StreamTenantKeys, error) {
	prefix, err := StreamEventPrefix(streamID, tenant)
	if err != nil {
		return StreamTenantKeys{}, err
	}
	return StreamTenantKeys{prefix: prefix}, nil
}

func (k StreamTenantKeys) span(mark byte) keyspace.Span {
	return keyenc.MarkSpan(k.prefix, mark, mark+1)
}

// Span returns the range of all the keys of the tenant (StreamEventSpan of
// the scope of the tenant).
func (k StreamTenantKeys) Span() keyspace.Span { return keyenc.PrefixSpan(k.prefix) }

// StatsKey returns the key of the counts of the tenant
// (StreamTenantStatsKey).
func (k StreamTenantKeys) StatsKey() []byte { return keyenc.MarkKey(k.prefix, streamTenantStatsMark) }

// BySeqSpan, ByVisibleAtSpan, SchedByTimeSpan, and SchedBySeqSpan return
// the ranges of StreamBySeqSpan, StreamByVisibleAtSpan,
// StreamSchedByTimeSpan, and StreamSchedBySeqSpan.
func (k StreamTenantKeys) BySeqSpan() keyspace.Span       { return k.span(streamBySeqMark) }
func (k StreamTenantKeys) ByVisibleAtSpan() keyspace.Span { return k.span(streamByVisibleAtMark) }
func (k StreamTenantKeys) SchedByTimeSpan() keyspace.Span { return k.span(streamSchedByTimeMark) }
func (k StreamTenantKeys) SchedBySeqSpan() keyspace.Span  { return k.span(streamSchedBySeqMark) }

// streamEventSpan returns the range of the keys of the kind stream_event of
// the stream and the tenant with mark after their prefix.
func streamEventSpan(streamID ids.ObjectID, tenant keyspace.Tenant, mark byte) (keyspace.Span, error) {
	key, err := streamEventKey(streamID, tenant, mark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// cutStreamEventKey reads the stream ID and the tenant of a key of the kind
// stream_event, and checks that mark follows them. rest is the bytes after
// mark.
func cutStreamEventKey(key []byte, mark byte, what string) (streamID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	streamID, tenant, rest, err = DecodeStreamEventPrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a stream_event key: the key is not a key %s", what)
	}
	return streamID, tenant, rest[1:], nil
}

// cutStreamMetaKey reads the stream ID of a key of the kind stream_meta, and
// checks that mark follows it and that size bytes follow mark.
func cutStreamMetaKey(key []byte, mark byte, size int, what string) (streamID ids.ObjectID, rest []byte, err error) {
	streamID, rest, err = DecodeStreamMetaPrefix(key)
	if err != nil {
		return 0, nil, err
	}
	if len(rest) != 1+size || rest[0] != mark {
		return 0, nil, fmt.Errorf("decode a stream_meta key: the key is not a key %s", what)
	}
	return streamID, rest[1:], nil
}

// StreamTenantStatsKey returns the key of the counts of the events of the
// stream and the tenant. It fails when the tenant ID has the byte that ends a
// tenant ID in a key, as each key of the kind stream_event does.
func StreamTenantStatsKey(streamID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return nil, err
	}
	return k.StatsKey(), nil
}

// IsTenantStatsKey reports whether key is a stream_event tenant-stats key.
func IsTenantStatsKey(key []byte) bool {
	_, _, err := DecodeStreamTenantStatsKey(key)
	return err == nil
}

// DecodeStreamTenantStatsKey reads a key that StreamTenantStatsKey made. It
// fails when the key is not such a key.
func DecodeStreamTenantStatsKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamTenantStatsMark, "of the counts of a tenant")
	if err != nil {
		return 0, keyspace.Tenant{}, err
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the counts of a tenant", len(rest))
	}
	return streamID, tenant, nil
}

// StreamBySeqKey returns the key of the visible event of the stream and the
// tenant with the sequence number seq.
func StreamBySeqKey(streamID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamBySeqMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(seq)), nil
}

// DecodeStreamBySeqKey reads a key that StreamBySeqKey made. It fails when
// the key is not such a key, or has bytes after the sequence number.
func DecodeStreamBySeqKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamBySeqMark, "of a visible event by sequence number")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the visible events by sequence number, want 8", len(rest))
	}
	return streamID, tenant, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// StreamBySeqSpan returns the range of the keys of the visible events of the
// stream and the tenant by sequence number.
func StreamBySeqSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.BySeqSpan(), nil
}

// StreamByEmittedAtKey returns the key of the visible event of the stream and
// the tenant that was emitted at emittedAt, in microseconds since the Unix
// epoch, with the sequence number seq.
func StreamByEmittedAtKey(streamID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamByEmittedAtMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(key, emittedAt, seq), nil
}

// DecodeStreamByEmittedAtKey reads a key that StreamByEmittedAtKey made.
func DecodeStreamByEmittedAtKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamByEmittedAtMark, "of a visible event by emitted_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	emittedAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the visible events by emitted_at")
	return streamID, tenant, emittedAt, seq, err
}

// StreamByEmittedAtSpan returns the range of the keys of the visible events
// of the stream and the tenant by emitted_at.
func StreamByEmittedAtSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return streamEventSpan(streamID, tenant, streamByEmittedAtMark)
}

// StreamByVisibleAtKey returns the key of the visible event of the stream and
// the tenant at the place (stamp, visibleAt, seq).
func StreamByVisibleAtKey(streamID ids.ObjectID, tenant keyspace.Tenant, stamp ids.Stamp, visibleAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamByVisibleAtMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendPlaceSeq(key, stamp, visibleAt, seq), nil
}

// DecodeStreamByVisibleAtKey reads a key that StreamByVisibleAtKey made.
func DecodeStreamByVisibleAtKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, stamp ids.Stamp, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamByVisibleAtMark, "of a visible event by visible_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, 0, err
	}
	stamp, visibleAt, seq, err = keyenc.DecodePlaceSeq(rest, "of the visible events by visible_at")
	return streamID, tenant, stamp, visibleAt, seq, err
}

// StreamByVisibleAtSpan returns the range of the keys of the visible events
// of the stream and the tenant by visible_at.
func StreamByVisibleAtSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.ByVisibleAtSpan(), nil
}

// StreamSchedByIDKey returns the key of the scheduled event of the stream and
// the tenant with the event ID eventID.
func StreamSchedByIDKey(streamID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByIDMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeStreamSchedByIDKey reads a key that StreamSchedByIDKey made.
func DecodeStreamSchedByIDKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByIDMark, "of a scheduled event by event ID")
	if err != nil {
		return 0, keyspace.Tenant{}, eventID, err
	}
	if len(rest) != 16 {
		return 0, keyspace.Tenant{}, eventID, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the scheduled events by event ID, want 16", len(rest))
	}
	return streamID, tenant, [16]byte(rest), nil
}

// StreamSchedByIDSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by event ID.
func StreamSchedByIDSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return streamEventSpan(streamID, tenant, streamSchedByIDMark)
}

// StreamSchedByTimeKey returns the key of the scheduled event of the stream
// and the tenant with the sequence number seq that becomes visible at
// visibleAt, in microseconds since the Unix epoch.
func StreamSchedByTimeKey(streamID ids.ObjectID, tenant keyspace.Tenant, visibleAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByTimeMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(key, visibleAt, seq), nil
}

// DecodeStreamSchedByTimeKey reads a key that StreamSchedByTimeKey made.
func DecodeStreamSchedByTimeKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByTimeMark, "of a scheduled event by visible_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	visibleAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the scheduled events by visible_at")
	return streamID, tenant, visibleAt, seq, err
}

// StreamSchedByTimeSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by visible_at.
func StreamSchedByTimeSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.SchedByTimeSpan(), nil
}

// StreamSchedByNameKey returns the key of the scheduled event of the stream
// and the tenant with the name name.
func StreamSchedByNameKey(streamID ids.ObjectID, tenant keyspace.Tenant, name string) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByNameMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendString(key, name), nil
}

// DecodeStreamSchedByNameKey reads a key that StreamSchedByNameKey made.
func DecodeStreamSchedByNameKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, name string, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByNameMark, "of a scheduled event by name")
	if err != nil {
		return 0, keyspace.Tenant{}, "", err
	}
	name, rest, err = keyenc.DecodeString(rest)
	if err != nil {
		return 0, keyspace.Tenant{}, "", err
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, "", fmt.Errorf("decode a stream_event key: the key has %d bytes after the name of a scheduled event", len(rest))
	}
	return streamID, tenant, name, nil
}

// StreamSchedByNameSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by name.
func StreamSchedByNameSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return streamEventSpan(streamID, tenant, streamSchedByNameMark)
}

// StreamSchedBySeqKey returns the key of the scheduled event of the stream
// and the tenant with the sequence number seq.
func StreamSchedBySeqKey(streamID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedBySeqMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(seq)), nil
}

// DecodeStreamSchedBySeqKey reads a key that StreamSchedBySeqKey made.
func DecodeStreamSchedBySeqKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedBySeqMark, "of a scheduled event by sequence number")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, keyspace.Tenant{}, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the scheduled events by sequence number, want 8", len(rest))
	}
	return streamID, tenant, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// StreamSchedBySeqSpan returns the range of the keys of the scheduled events
// of the stream and the tenant by sequence number.
func StreamSchedBySeqSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewStreamTenantKeys(streamID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.SchedBySeqSpan(), nil
}

// StreamSchedByEmittedAtKey returns the key of the scheduled event of the
// stream and the tenant that was emitted at emittedAt, in microseconds since
// the Unix epoch, with the sequence number seq.
func StreamSchedByEmittedAtKey(streamID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamSchedByEmittedMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(key, emittedAt, seq), nil
}

// DecodeStreamSchedByEmittedAtKey reads a key that StreamSchedByEmittedAtKey
// made.
func DecodeStreamSchedByEmittedAtKey(key []byte) (streamID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamSchedByEmittedMark, "of a scheduled event by emitted_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	emittedAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the scheduled events by emitted_at")
	return streamID, tenant, emittedAt, seq, err
}

// StreamSchedByEmittedAtSpan returns the range of the keys of the scheduled
// events of the stream and the tenant by emitted_at.
func StreamSchedByEmittedAtSpan(streamID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return streamEventSpan(streamID, tenant, streamSchedByEmittedMark)
}

// StreamShardStatsKey returns the key of the counts of the events of the
// stream on the shard.
func StreamShardStatsKey(streamID ids.ObjectID) []byte {
	return append(StreamMetaPrefix(streamID), streamShardStatsMark)
}

// StreamShardAgeKey returns the key of the oldest visible event of a tenant
// of the stream, which became visible at visibleAt, in microseconds since the
// Unix epoch, and has the sequence number seq.
func StreamShardAgeKey(streamID ids.ObjectID, visibleAt ids.EpochMicros, seq ids.StreamSeq) []byte {
	return keyenc.AppendTimeSeq(append(StreamMetaPrefix(streamID), streamShardAgeMark), visibleAt, seq)
}

// DecodeStreamShardAgeKey reads a key that StreamShardAgeKey made.
func DecodeStreamShardAgeKey(key []byte) (streamID ids.ObjectID, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, rest, err := cutStreamMetaKey(key, streamShardAgeMark, 16, "of the oldest visible event of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	visibleAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the oldest visible events")
	return streamID, visibleAt, seq, err
}

// StreamShardAgeSpan returns the range of the keys of the oldest visible
// events of the tenants of the stream.
func StreamShardAgeSpan(streamID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(append(StreamMetaPrefix(streamID), streamShardAgeMark))
}

// StreamShardSchedKey returns the key of the next scheduled event of a
// tenant of the stream, which becomes visible at visibleAt, in microseconds
// since the Unix epoch, and has the sequence number seq.
func StreamShardSchedKey(streamID ids.ObjectID, visibleAt ids.EpochMicros, seq ids.StreamSeq) []byte {
	return keyenc.AppendTimeSeq(append(StreamMetaPrefix(streamID), streamShardSchedMark), visibleAt, seq)
}

// DecodeStreamShardSchedKey reads a key that StreamShardSchedKey made.
func DecodeStreamShardSchedKey(key []byte) (streamID ids.ObjectID, visibleAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	streamID, rest, err := cutStreamMetaKey(key, streamShardSchedMark, 16, "of the next scheduled event of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	visibleAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the next scheduled events")
	return streamID, visibleAt, seq, err
}

// StreamShardSchedSpan returns the range of the keys of the next scheduled
// events of the tenants of the stream.
func StreamShardSchedSpan(streamID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(append(StreamMetaPrefix(streamID), streamShardSchedMark))
}

// StreamShardMinPosKey returns the key of the lowest position pos of a live
// event of the owner of positions of the stream.
func StreamShardMinPosKey(streamID ids.ObjectID, pos ids.StreamPos, owner StreamOwner) []byte {
	key := binary.BigEndian.AppendUint64(append(StreamMetaPrefix(streamID), streamShardMinPosMark), uint64(pos))
	if owner.consumer {
		return binary.BigEndian.AppendUint64(append(key, streamOwnerConsumerKind), uint64(owner.consumerID))
	}
	return append(key, streamOwnerTenantKind)
}

// DecodeStreamShardMinPosKey reads a key that StreamShardMinPosKey made. It
// fails on an owner kind that it does not know.
func DecodeStreamShardMinPosKey(key []byte) (streamID ids.ObjectID, pos ids.StreamPos, owner StreamOwner, err error) {
	streamID, rest, err := DecodeStreamMetaPrefix(key)
	if err != nil {
		return 0, 0, StreamOwner{}, err
	}
	const what = "decode a stream_meta key of the lowest position of the live events of an owner"
	if len(rest) < 1+8+1 || rest[0] != streamShardMinPosMark {
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the key is not such a key", what)
	}
	pos, rest = ids.StreamPos(binary.BigEndian.Uint64(rest[1:])), rest[9:]
	switch kind := rest[0]; {
	case kind == streamOwnerTenantKind && len(rest) == 1:
		return streamID, pos, StreamOwnerTenant, nil
	case kind == streamOwnerConsumerKind && len(rest) == 9:
		return streamID, pos, StreamOwnerConsumer(ids.ObjectID(binary.BigEndian.Uint64(rest[1:]))), nil
	case kind == streamOwnerTenantKind || kind == streamOwnerConsumerKind:
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the owner of the kind %d has %d bytes after its kind", what, kind, len(rest)-1)
	default:
		return 0, 0, StreamOwner{}, fmt.Errorf("%s: the owner has the kind %d, which has no meaning", what, kind)
	}
}

// StreamShardMinPosSpan returns the range of the keys of the lowest positions
// of the live events of the owners of positions of the stream.
func StreamShardMinPosSpan(streamID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(append(StreamMetaPrefix(streamID), streamShardMinPosMark))
}

// EncodeStreamTenantPart returns the tenant part of the tenant, as a
// stream_event key has it: the value of a key of the oldest visible event,
// of the next scheduled event, of the lowest position of an owner, and of
// the oldest event that no Consumer took of a tenant. It
// fails when the tenant ID has the byte that ends a tenant ID in a key.
func EncodeStreamTenantPart(tenant keyspace.Tenant) ([]byte, error) {
	v, err := keyenc.AppendTenant(nil, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode the value of a key of the kind %s: %w", keys.StreamMeta.Name(), err)
	}
	return v, nil
}

// DecodeStreamTenantPart reads a value that EncodeStreamTenantPart made.
func DecodeStreamTenantPart(value []byte) (keyspace.Tenant, error) {
	tenant, rest, err := keyenc.DecodeTenant(value)
	if err != nil {
		return keyspace.Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: %w", keys.StreamMeta.Name(), err)
	}
	if len(rest) != 0 {
		return keyspace.Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: the value has %d bytes after the tenant", keys.StreamMeta.Name(), len(rest))
	}
	return tenant, nil
}

// StreamEventRef is where an event is, and how large it is.
type StreamEventRef struct {
	// Pos is the position of the event in the Stream layer.
	Pos ids.StreamPos
	// Size is the size of the event that the limits of the Stream count.
	Size uint32
}

// AppendEventRef appends r to the value v: 8 bytes of the position and 4
// bytes of the size, in big-endian order.
func AppendEventRef(v []byte, r StreamEventRef) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(v, uint64(r.Pos)), r.Size)
}

// ReadEventRef reads a StreamEventRef that AppendEventRef wrote at the start
// of v, which has at least 12 bytes.
func ReadEventRef(v []byte) StreamEventRef {
	return StreamEventRef{Pos: ids.StreamPos(binary.BigEndian.Uint64(v)), Size: binary.BigEndian.Uint32(v[8:])}
}

// StreamBySeqValue is the value of a key of a visible event by sequence
// number.
type StreamBySeqValue struct {
	StreamEventRef
	// Stamp is the stamp of the entry that assigned the event's sequence
	// number.
	Stamp ids.Stamp
	// EmittedAt is the commit time of the event, and VisibleAt the time from
	// which it is visible, in microseconds since the Unix epoch.
	EmittedAt ids.EpochMicros
	VisibleAt ids.EpochMicros
}

// EncodeStreamBySeqValue returns the value of a key of a visible event by
// sequence number.
func EncodeStreamBySeqValue(v StreamBySeqValue) []byte {
	out := AppendEventRef(make([]byte, 0, streamBySeqValueSize), v.StreamEventRef)
	return keyenc.AppendTime(keyenc.AppendTime(keyenc.AppendStamp(out, v.Stamp), v.EmittedAt), v.VisibleAt)
}

// DecodeStreamBySeqValue reads a value that EncodeStreamBySeqValue made.
func DecodeStreamBySeqValue(value []byte) (StreamBySeqValue, error) {
	if len(value) != streamBySeqValueSize {
		return StreamBySeqValue{}, fmt.Errorf("decode the value of a visible event by sequence number: it has %d bytes, want %d", len(value), streamBySeqValueSize)
	}
	return StreamBySeqValue{StreamEventRef: ReadEventRef(value), Stamp: keyenc.DecodeStamp(value[12:]), EmittedAt: keyenc.DecodeTime(value[20:]), VisibleAt: keyenc.DecodeTime(value[28:])}, nil
}

// StreamByEmittedAtValue is the value of a key of a visible event by
// emitted_at.
type StreamByEmittedAtValue struct {
	StreamEventRef
	// VisibleAt is the time from which the event is visible, in
	// microseconds since the Unix epoch.
	VisibleAt ids.EpochMicros
}

// EncodeStreamByEmittedAtValue returns the value of a key of a visible event
// by emitted_at.
func EncodeStreamByEmittedAtValue(v StreamByEmittedAtValue) []byte {
	return keyenc.AppendTime(AppendEventRef(make([]byte, 0, streamByEmittedAtValueSize), v.StreamEventRef), v.VisibleAt)
}

// DecodeStreamByEmittedAtValue reads a value that
// EncodeStreamByEmittedAtValue made.
func DecodeStreamByEmittedAtValue(value []byte) (StreamByEmittedAtValue, error) {
	if len(value) != streamByEmittedAtValueSize {
		return StreamByEmittedAtValue{}, fmt.Errorf("decode the value of a visible event by emitted_at: it has %d bytes, want %d", len(value), streamByEmittedAtValueSize)
	}
	return StreamByEmittedAtValue{StreamEventRef: ReadEventRef(value), VisibleAt: keyenc.DecodeTime(value[12:])}, nil
}

// StreamByVisibleAtValue is the value of a key of a visible event by
// visible_at: what the order of the events as they became visible needs
// without the bytes of the event.
type StreamByVisibleAtValue struct {
	StreamEventRef
	// EmittedAt is the commit time of the event, in microseconds since the
	// Unix epoch.
	EmittedAt ids.EpochMicros
	EventID   [16]byte
	// OrderingKey is the ordering key of the event, when it has one.
	OrderingKey opt.Val[string]
}

// EncodeStreamByVisibleAtValue returns the value of a key of a visible event
// by visible_at.
func EncodeStreamByVisibleAtValue(v StreamByVisibleAtValue) []byte {
	orderingKey, _ := v.OrderingKey.Get()
	out := make([]byte, 0, 8+4+8+16+binary.MaxVarintLen64+1+len(orderingKey))
	out = keyenc.AppendTime(AppendEventRef(out, v.StreamEventRef), v.EmittedAt)
	out = append(out, v.EventID[:]...)
	return keyenc.AppendOptional(out, v.OrderingKey)
}

// DecodeStreamByVisibleAtValue reads a value that
// EncodeStreamByVisibleAtValue made.
func DecodeStreamByVisibleAtValue(value []byte) (StreamByVisibleAtValue, error) {
	const fixed = 8 + 4 + 8 + 16
	if len(value) < fixed {
		return StreamByVisibleAtValue{}, fmt.Errorf("decode the value of a visible event by visible_at: it has %d bytes, want at least %d", len(value), fixed)
	}
	v := StreamByVisibleAtValue{StreamEventRef: ReadEventRef(value), EmittedAt: keyenc.DecodeTime(value[12:]), EventID: [16]byte(value[20:fixed])}
	r := keyenc.NewFieldReader(value[fixed:], "a visible event by visible_at")
	v.OrderingKey = r.Optional()
	return v, r.End()
}

// StreamScheduled is the value of a key of a scheduled event by event ID:
// all that the event needs to become visible, to be canceled, and to be
// read as a scheduled event, without the bytes of the event.
type StreamScheduled struct {
	StreamEventRef
	Seq ids.StreamSeq
	// Stamp is the stamp of the entry that assigned the event's sequence
	// number.
	Stamp ids.Stamp
	// EmittedAt is the commit time of the event, and VisibleAt the time at
	// which it becomes visible, in microseconds since the Unix epoch.
	EmittedAt ids.EpochMicros
	VisibleAt ids.EpochMicros
	// AfterMicros is the period of VISIBLE AFTER, more than 0, or 0 for an
	// event of VISIBLE AT.
	AfterMicros ids.DurationMicros
	// Token is the token of the receipt of the event.
	Token uint64
	// Name is the name of the event, when it has one.
	Name opt.Val[string]
	// OrderingKey is the ordering key of the event, when it has one.
	OrderingKey opt.Val[string]
}

// EncodeStreamScheduled returns the value of a key of a scheduled event by
// event ID.
func EncodeStreamScheduled(v StreamScheduled) []byte {
	name, _ := v.Name.Get()
	orderingKey, _ := v.OrderingKey.Get()
	out := make([]byte, 0, 8+4+6*8+2*binary.MaxVarintLen64+2+len(name)+len(orderingKey))
	out = binary.BigEndian.AppendUint64(AppendEventRef(out, v.StreamEventRef), uint64(v.Seq))
	out = keyenc.AppendDuration(keyenc.AppendTime(keyenc.AppendTime(keyenc.AppendStamp(out, v.Stamp), v.EmittedAt), v.VisibleAt), v.AfterMicros)
	out = binary.BigEndian.AppendUint64(out, v.Token)
	out = keyenc.AppendOptional(out, v.Name)
	return keyenc.AppendOptional(out, v.OrderingKey)
}

// DecodeStreamScheduled reads a value that EncodeStreamScheduled made.
func DecodeStreamScheduled(value []byte) (StreamScheduled, error) {
	const fixed = 8 + 4 + 6*8
	if len(value) < fixed {
		return StreamScheduled{}, fmt.Errorf("decode the value of a scheduled event by event ID: it has %d bytes, want at least %d", len(value), fixed)
	}
	v := StreamScheduled{
		StreamEventRef: ReadEventRef(value),
		Seq:            ids.StreamSeq(binary.BigEndian.Uint64(value[12:])),
		Stamp:          keyenc.DecodeStamp(value[20:]),
		EmittedAt:      keyenc.DecodeTime(value[28:]),
		VisibleAt:      keyenc.DecodeTime(value[36:]),
		AfterMicros:    keyenc.DecodeDuration(value[44:]),
		Token:          binary.BigEndian.Uint64(value[52:]),
	}
	r := keyenc.NewFieldReader(value[fixed:], "a scheduled event by event ID")
	v.Name = r.Optional()
	v.OrderingKey = r.Optional()
	return v, r.End()
}

// EncodeStreamEventIDValue returns the value of a key that names an event
// by its event ID: a key of a scheduled event by name, by sequence number,
// or by emitted_at, and a key of the ordering key that a Consumer holds.
func EncodeStreamEventIDValue(eventID [16]byte) []byte {
	return append(make([]byte, 0, StreamEventIDValueSize), eventID[:]...)
}

// DecodeStreamEventIDValue reads a value that EncodeStreamEventIDValue made.
func DecodeStreamEventIDValue(value []byte) ([16]byte, error) {
	if len(value) != StreamEventIDValueSize {
		return [16]byte{}, fmt.Errorf("decode the event ID of an event: the value has %d bytes, want %d", len(value), StreamEventIDValueSize)
	}
	return [16]byte(value), nil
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
	OldestVisibleAt  ids.EpochMicros
	OldestVisibleSeq ids.StreamSeq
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
	NextScheduledAt  ids.EpochMicros
	NextScheduledSeq ids.StreamSeq
	// MinLivePos is the lowest position of an event of the tenant, visible
	// or scheduled: the part of the key of the tenant among the lowest
	// positions of the live events of the stream.
	MinLivePos ids.StreamPos
	// MaxEmitDelay is the largest non-negative difference between the stamp
	// of the entry that assigned an event's sequence number and the event's
	// emitted_at, in microseconds, over events added while the tenant holds
	// events in the stream.
	MaxEmitDelay ids.DurationMicros
}

// Events returns the number of the events of s, visible and scheduled, and
// the sum of their sizes.
func (s StreamTenantStats) Events() (count, bytes uint64) {
	return s.VisibleCount + s.ScheduledCount, s.VisibleBytes + s.ScheduledBytes
}

// EncodeStreamTenantStats returns the value of the key of the counts of a
// tenant.
func EncodeStreamTenantStats(s StreamTenantStats) []byte {
	v := make([]byte, 0, StreamTenantStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.VisibleCount)
	v = binary.BigEndian.AppendUint64(v, s.VisibleBytes)
	v = keyenc.AppendTime(v, s.OldestVisibleAt)
	v = binary.BigEndian.AppendUint64(v, uint64(s.OldestVisibleSeq))
	v = binary.BigEndian.AppendUint64(v, s.ScheduledCount)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledBytes)
	v = keyenc.AppendTime(v, s.NextScheduledAt)
	v = binary.BigEndian.AppendUint64(v, uint64(s.NextScheduledSeq))
	v = binary.BigEndian.AppendUint64(v, uint64(s.MinLivePos))
	return keyenc.AppendDuration(v, s.MaxEmitDelay)
}

// DecodeStreamTenantStats reads a value that EncodeStreamTenantStats made.
func DecodeStreamTenantStats(value []byte) (StreamTenantStats, error) {
	if len(value) != StreamTenantStatsValueSize {
		return StreamTenantStats{}, fmt.Errorf("decode the counts of the events of a tenant: the value has %d bytes, want %d", len(value), StreamTenantStatsValueSize)
	}
	maxEmitDelay := keyenc.DecodeDuration(value[72:])
	if maxEmitDelay < 0 {
		return StreamTenantStats{}, fmt.Errorf("decode the counts of the events of a tenant: max_emit_delay %d is negative", maxEmitDelay)
	}
	return StreamTenantStats{
		VisibleCount:     binary.BigEndian.Uint64(value),
		VisibleBytes:     binary.BigEndian.Uint64(value[8:]),
		OldestVisibleAt:  keyenc.DecodeTime(value[16:]),
		OldestVisibleSeq: ids.StreamSeq(binary.BigEndian.Uint64(value[24:])),
		ScheduledCount:   binary.BigEndian.Uint64(value[32:]),
		ScheduledBytes:   binary.BigEndian.Uint64(value[40:]),
		NextScheduledAt:  keyenc.DecodeTime(value[48:]),
		NextScheduledSeq: ids.StreamSeq(binary.BigEndian.Uint64(value[56:])),
		MinLivePos:       ids.StreamPos(binary.BigEndian.Uint64(value[64:])),
		MaxEmitDelay:     maxEmitDelay,
	}, nil
}

// StreamShardStats is the value of the key of the counts of the events of a
// stream on a shard.
type StreamShardStats struct {
	// NextSeq is the sequence number that the next event gets, at least 1.
	// A stream with no such key on the shard gives its first event 1.
	NextSeq ids.StreamSeq
	// VisibleCount is the number of the visible events, and VisibleBytes the
	// sum of their sizes.
	VisibleCount uint64
	VisibleBytes uint64
	// ScheduledCount is the number of the scheduled events, and
	// ScheduledBytes the sum of their sizes.
	ScheduledCount uint64
	ScheduledBytes uint64
}

// Events returns the number of the events of s, visible and scheduled, and
// the sum of their sizes.
func (s StreamShardStats) Events() (count, bytes uint64) {
	return s.VisibleCount + s.ScheduledCount, s.VisibleBytes + s.ScheduledBytes
}

// EncodeStreamShardStats returns the value of the key of the counts of a
// stream on a shard.
func EncodeStreamShardStats(s StreamShardStats) []byte {
	v := make([]byte, 0, StreamShardStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, uint64(s.NextSeq))
	v = binary.BigEndian.AppendUint64(v, s.VisibleCount)
	v = binary.BigEndian.AppendUint64(v, s.VisibleBytes)
	v = binary.BigEndian.AppendUint64(v, s.ScheduledCount)
	return binary.BigEndian.AppendUint64(v, s.ScheduledBytes)
}

// DecodeStreamShardStats reads a value that EncodeStreamShardStats made.
func DecodeStreamShardStats(value []byte) (StreamShardStats, error) {
	if len(value) != StreamShardStatsValueSize {
		return StreamShardStats{}, fmt.Errorf("decode the counts of the events of a stream on a shard: the value has %d bytes, want %d", len(value), StreamShardStatsValueSize)
	}
	return StreamShardStats{
		NextSeq:        ids.StreamSeq(binary.BigEndian.Uint64(value)),
		VisibleCount:   binary.BigEndian.Uint64(value[8:]),
		VisibleBytes:   binary.BigEndian.Uint64(value[16:]),
		ScheduledCount: binary.BigEndian.Uint64(value[24:]),
		ScheduledBytes: binary.BigEndian.Uint64(value[32:]),
	}, nil
}
