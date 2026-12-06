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
// has, in which order, and how large they are.
//
// After its prefix, the stream ID and the tenant part, a stream_event key has
// one byte that says what it is:
//
//   - 0x01, by sequence number: prefix || 0x01 || seq (8 bytes, big
//     endian). The value is the position (8 bytes, big endian), the size (4
//     bytes, big endian), and emitted_at in microseconds (8 bytes, big
//     endian, two's complement).
//   - 0x02, by time: prefix || 0x02 || emitted_at (8 bytes, ordered) || seq
//     (8 bytes, big endian). The value is the position and the size.
//   - 0x03, the counts of the tenant: prefix || 0x03. The value is the
//     number of events (8 bytes), their size (8 bytes), and the visible_at
//     (8 bytes, ordered) and the seq (8 bytes) of the oldest event.
//
// After its prefix, the stream ID, a stream_meta key has one byte too:
//
//   - 0x00, the counts of the shard: prefix || 0x00. The value is the next
//     sequence number (8 bytes), the number of events (8 bytes), and their
//     size (8 bytes), all big endian.
//   - 0x01, the oldest event of a tenant: prefix || 0x01 || visible_at (8
//     bytes, ordered) || seq (8 bytes, big endian). The value is the tenant
//     part of the tenant, as a stream_event key has it.
//
// The ordered encoding of a time keeps the order of the values. The size of
// an event is the size that the limits of a Stream count: the bytes of its
// payload and of the names and the values of its headers.

// The bytes after the prefix of a key of the kind stream_event.
const (
	streamBySeqMark       byte = 0x01
	streamByTimeMark      byte = 0x02
	streamTenantStatsMark byte = 0x03
)

// The bytes after the prefix of a key of the kind stream_meta.
const (
	streamShardStatsMark byte = 0x00
	streamShardAgeMark   byte = 0x01
)

// The sizes of the values of the keys of the kinds stream_event and
// stream_meta.
const (
	streamBySeqValueSize       = 8 + 4 + 8
	streamByTimeValueSize      = 8 + 4
	streamTenantStatsValueSize = 8 + 8 + 8 + 8
	streamShardStatsValueSize  = 8 + 8 + 8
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

// StreamBySeqKey returns the key of the event of the stream and the tenant
// with the sequence number seq, in the index by sequence number. It fails
// when the tenant ID has the byte that ends a tenant ID in a key.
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
	streamID, tenant, rest, err := cutStreamEventKey(key, streamBySeqMark, "by sequence number")
	if err != nil {
		return 0, Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, Tenant{}, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the index by sequence number, want 8", len(rest))
	}
	return streamID, tenant, binary.BigEndian.Uint64(rest), nil
}

// StreamBySeqSpan returns the range of the keys of the index by sequence
// number of the stream and the tenant. It fails as StreamBySeqKey does.
func StreamBySeqSpan(streamID uint64, tenant Tenant) (Span, error) {
	key, err := streamEventKey(streamID, tenant, streamBySeqMark)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// StreamByTimeKey returns the key of the event of the stream and the tenant
// that was emitted at emittedAt, in microseconds since the Unix epoch, with
// the sequence number seq, in the index by time. It fails as StreamBySeqKey
// does.
func StreamByTimeKey(streamID uint64, tenant Tenant, emittedAt int64, seq uint64) ([]byte, error) {
	key, err := streamEventKey(streamID, tenant, streamByTimeMark)
	if err != nil {
		return nil, err
	}
	key = keyenc.AppendInt64(key, emittedAt)
	return binary.BigEndian.AppendUint64(key, seq), nil
}

// DecodeStreamByTimeKey reads a key that StreamByTimeKey made. It fails when
// the key is not such a key, or has bytes after the sequence number.
func DecodeStreamByTimeKey(key []byte) (streamID uint64, tenant Tenant, emittedAt int64, seq uint64, err error) {
	streamID, tenant, rest, err := cutStreamEventKey(key, streamByTimeMark, "by time")
	if err != nil {
		return 0, Tenant{}, 0, 0, err
	}
	if len(rest) != 16 {
		return 0, Tenant{}, 0, 0, fmt.Errorf("decode a stream_event key: the key has %d bytes after the mark of the index by time, want 16", len(rest))
	}
	emittedAt, rest, _ = keyenc.DecodeInt64(rest)
	return streamID, tenant, emittedAt, binary.BigEndian.Uint64(rest), nil
}

// StreamByTimeSpan returns the range of the keys of the index by time of the
// stream and the tenant. It fails as StreamBySeqKey does.
func StreamByTimeSpan(streamID uint64, tenant Tenant) (Span, error) {
	key, err := streamEventKey(streamID, tenant, streamByTimeMark)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// StreamTenantStatsKey returns the key of the counts of the events of the
// stream and the tenant. It fails as StreamBySeqKey does.
func StreamTenantStatsKey(streamID uint64, tenant Tenant) ([]byte, error) {
	return streamEventKey(streamID, tenant, streamTenantStatsMark)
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

// StreamShardStatsKey returns the key of the counts of the events of the
// stream on the shard.
func StreamShardStatsKey(streamID uint64) []byte {
	return append(StreamMetaPrefix(streamID), streamShardStatsMark)
}

// StreamShardAgeKey returns the key of the oldest event of a tenant of the
// stream, which became visible at visibleAt, in microseconds since the Unix
// epoch, and has the sequence number seq.
func StreamShardAgeKey(streamID uint64, visibleAt int64, seq uint64) []byte {
	key := append(StreamMetaPrefix(streamID), streamShardAgeMark)
	key = keyenc.AppendInt64(key, visibleAt)
	return binary.BigEndian.AppendUint64(key, seq)
}

// DecodeStreamShardAgeKey reads a key that StreamShardAgeKey made. It fails
// when the key is not such a key, or has bytes after the sequence number.
func DecodeStreamShardAgeKey(key []byte) (streamID uint64, visibleAt int64, seq uint64, err error) {
	streamID, rest, err := DecodeStreamMetaPrefix(key)
	if err != nil {
		return 0, 0, 0, err
	}
	if len(rest) != 17 || rest[0] != streamShardAgeMark {
		return 0, 0, 0, fmt.Errorf("decode a stream_meta key: the key is not a key of the oldest event of a tenant")
	}
	visibleAt, rest, _ = keyenc.DecodeInt64(rest[1:])
	return streamID, visibleAt, binary.BigEndian.Uint64(rest), nil
}

// StreamShardAgeSpan returns the range of the keys of the oldest events of
// the tenants of the stream.
func StreamShardAgeSpan(streamID uint64) Span {
	return prefixSpan(append(StreamMetaPrefix(streamID), streamShardAgeMark))
}

// StreamEventRef is where an event is, and how large it is: the value of a
// key of the index by time.
type StreamEventRef struct {
	// Pos is the position of the event in the Stream layer.
	Pos uint64
	// Size is the size of the event that the limits of the Stream count.
	Size uint32
}

// EncodeStreamByTimeValue returns the value of a key of the index by time.
func EncodeStreamByTimeValue(r StreamEventRef) []byte {
	v := make([]byte, 0, streamByTimeValueSize)
	v = binary.BigEndian.AppendUint64(v, r.Pos)
	return binary.BigEndian.AppendUint32(v, r.Size)
}

// DecodeStreamByTimeValue reads a value that EncodeStreamByTimeValue made.
func DecodeStreamByTimeValue(value []byte) (StreamEventRef, error) {
	if len(value) != streamByTimeValueSize {
		return StreamEventRef{}, fmt.Errorf("decode the value of a stream_event key by time: it has %d bytes, want %d", len(value), streamByTimeValueSize)
	}
	return StreamEventRef{Pos: binary.BigEndian.Uint64(value), Size: binary.BigEndian.Uint32(value[8:])}, nil
}

// StreamBySeqValue is the value of a key of the index by sequence number.
type StreamBySeqValue struct {
	StreamEventRef
	// EmittedAt is the commit time of the event, in microseconds since the
	// Unix epoch.
	EmittedAt int64
}

// EncodeStreamBySeqValue returns the value of a key of the index by
// sequence number.
func EncodeStreamBySeqValue(v StreamBySeqValue) []byte {
	out := make([]byte, 0, streamBySeqValueSize)
	out = binary.BigEndian.AppendUint64(out, v.Pos)
	out = binary.BigEndian.AppendUint32(out, v.Size)
	return binary.BigEndian.AppendUint64(out, uint64(v.EmittedAt))
}

// DecodeStreamBySeqValue reads a value that EncodeStreamBySeqValue made.
func DecodeStreamBySeqValue(value []byte) (StreamBySeqValue, error) {
	if len(value) != streamBySeqValueSize {
		return StreamBySeqValue{}, fmt.Errorf("decode the value of a stream_event key by sequence number: it has %d bytes, want %d", len(value), streamBySeqValueSize)
	}
	return StreamBySeqValue{
		StreamEventRef: StreamEventRef{Pos: binary.BigEndian.Uint64(value), Size: binary.BigEndian.Uint32(value[8:])},
		EmittedAt:      int64(binary.BigEndian.Uint64(value[12:])),
	}, nil
}

// StreamTenantStats is the value of the key of the counts of the events of a
// tenant. A tenant with no event has no such key.
type StreamTenantStats struct {
	// EventCount is the number of the events, at least 1, and SizeBytes the
	// sum of their sizes.
	EventCount uint64
	SizeBytes  uint64
	// OldestVisibleAt, in microseconds since the Unix epoch, and OldestSeq
	// are the visible_at and the sequence number of the oldest event: the
	// parts of the key of the tenant among the oldest events of the tenants
	// of the stream.
	OldestVisibleAt int64
	OldestSeq       uint64
}

// EncodeStreamTenantStats returns the value of the key of the counts of a
// tenant.
func EncodeStreamTenantStats(s StreamTenantStats) []byte {
	v := make([]byte, 0, streamTenantStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.EventCount)
	v = binary.BigEndian.AppendUint64(v, s.SizeBytes)
	v = keyenc.AppendInt64(v, s.OldestVisibleAt)
	return binary.BigEndian.AppendUint64(v, s.OldestSeq)
}

// DecodeStreamTenantStats reads a value that EncodeStreamTenantStats made.
func DecodeStreamTenantStats(value []byte) (StreamTenantStats, error) {
	if len(value) != streamTenantStatsValueSize {
		return StreamTenantStats{}, fmt.Errorf("decode the counts of the events of a tenant: the value has %d bytes, want %d", len(value), streamTenantStatsValueSize)
	}
	s := StreamTenantStats{EventCount: binary.BigEndian.Uint64(value), SizeBytes: binary.BigEndian.Uint64(value[8:])}
	s.OldestVisibleAt, _, _ = keyenc.DecodeInt64(value[16:])
	s.OldestSeq = binary.BigEndian.Uint64(value[24:])
	return s, nil
}

// StreamShardStats is the value of the key of the counts of the events of a
// stream on a shard.
type StreamShardStats struct {
	// NextSeq is the sequence number that the next event gets, at least 1.
	// A stream with no such key on the shard gives its first event 1.
	NextSeq uint64
	// EventCount is the number of the events, and SizeBytes the sum of their
	// sizes.
	EventCount uint64
	SizeBytes  uint64
}

// EncodeStreamShardStats returns the value of the key of the counts of a
// stream on a shard.
func EncodeStreamShardStats(s StreamShardStats) []byte {
	v := make([]byte, 0, streamShardStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.NextSeq)
	v = binary.BigEndian.AppendUint64(v, s.EventCount)
	return binary.BigEndian.AppendUint64(v, s.SizeBytes)
}

// DecodeStreamShardStats reads a value that EncodeStreamShardStats made.
func DecodeStreamShardStats(value []byte) (StreamShardStats, error) {
	if len(value) != streamShardStatsValueSize {
		return StreamShardStats{}, fmt.Errorf("decode the counts of the events of a stream on a shard: the value has %d bytes, want %d", len(value), streamShardStatsValueSize)
	}
	return StreamShardStats{
		NextSeq:    binary.BigEndian.Uint64(value),
		EventCount: binary.BigEndian.Uint64(value[8:]),
		SizeBytes:  binary.BigEndian.Uint64(value[16:]),
	}, nil
}

// EncodeStreamShardAgeValue returns the value of the key of the oldest event
// of the tenant: its tenant part, as a stream_event key has it. It fails when
// the tenant ID has the byte that ends a tenant ID in a key.
func EncodeStreamShardAgeValue(tenant Tenant) ([]byte, error) {
	v, err := appendTenant(nil, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode the value of a key of the kind %s: %w", keys.StreamMeta.Name(), err)
	}
	return v, nil
}

// DecodeStreamShardAgeValue reads a value that EncodeStreamShardAgeValue
// made.
func DecodeStreamShardAgeValue(value []byte) (Tenant, error) {
	tenant, rest, err := decodeTenant(value)
	if err != nil {
		return Tenant{}, fmt.Errorf("decode the tenant of the oldest event of a tenant: %w", err)
	}
	if len(rest) != 0 {
		return Tenant{}, fmt.Errorf("decode the tenant of the oldest event of a tenant: the value has %d bytes after the tenant", len(rest))
	}
	return tenant, nil
}
