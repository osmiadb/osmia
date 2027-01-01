package eventkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// Sub-mark bytes following an event_entry (0x2e) prefix.
const (
	eventTenantStatsMark byte = 0x00
	eventBySeqMark       byte = 0x01
	eventByEmittedAtMark byte = 0x02
)

// Sub-mark bytes following an event_meta (0x2f) prefix.
const (
	eventShardStatsMark       byte = 0x00
	eventShardAgeMark         byte = 0x01
	eventShardMinPosMark      byte = 0x02
	eventShardDiffPendingMark byte = 0x03
)

// Fixed byte sizes of encoded eventkey values.
const (
	EventTenantStatsValueSize = 6 * 8
	EventBySeqValueSize       = 8 + 4 + 8 + 8
	EventByEmittedAtValueSize = 8 + 4
	EventShardStatsValueSize  = 3 * 8
	EventDiffPendingValueSize = 8 + 1
)

// EventTenantKeys pre-encodes the event_entry prefix for one (eventID, tenant)
// pair. Its zero value is invalid and must be constructed via
// NewEventTenantKeys.
type EventTenantKeys struct {
	prefix []byte
	valid  bool
}

// NewEventTenantKeys returns the EventTenantKeys for eventID and tenant. It
// fails when tenant cannot be encoded in a key.
func NewEventTenantKeys(eventID ids.ObjectID, tenant keyspace.Tenant) (EventTenantKeys, error) {
	prefix, err := EventEntryPrefix(eventID, tenant)
	if err != nil {
		return EventTenantKeys{}, err
	}
	return EventTenantKeys{prefix: prefix, valid: true}, nil
}

func (k EventTenantKeys) mustPrefix() []byte {
	if !k.valid {
		panic("eventkey: zero EventTenantKeys used without NewEventTenantKeys")
	}
	return k.prefix
}

func (k EventTenantKeys) span(mark byte) keyspace.Span {
	return keyenc.MarkSpan(k.mustPrefix(), mark, mark+1)
}

// Span returns the range of all event_entry keys for the tenant.
func (k EventTenantKeys) Span() keyspace.Span { return keyenc.PrefixSpan(k.mustPrefix()) }

// StatsKey returns the event_entry tenant-stats key (sub-mark 0x00).
func (k EventTenantKeys) StatsKey() []byte {
	return keyenc.MarkKey(k.mustPrefix(), eventTenantStatsMark)
}

// BySeqSpan returns the range of EventBySeq keys (sub-mark 0x01).
func (k EventTenantKeys) BySeqSpan() keyspace.Span { return k.span(eventBySeqMark) }

// ByEmittedAtSpan returns the range of EventByEmittedAt keys (sub-mark 0x02).
func (k EventTenantKeys) ByEmittedAtSpan() keyspace.Span { return k.span(eventByEmittedAtMark) }

func eventEntryKey(eventID ids.ObjectID, tenant keyspace.Tenant, mark byte) ([]byte, error) {
	prefix, err := EventEntryPrefix(eventID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

func eventEntrySpan(eventID ids.ObjectID, tenant keyspace.Tenant, mark byte) (keyspace.Span, error) {
	key, err := eventEntryKey(eventID, tenant, mark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

func cutEventEntryKey(key []byte, mark byte, what string) (eventID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	eventID, tenant, rest, err = DecodeEventEntryPrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode an event_entry key: the key is not a key %s", what)
	}
	return eventID, tenant, rest[1:], nil
}

func cutEventMetaKey(key []byte, mark byte, size int, what string) (eventID ids.ObjectID, rest []byte, err error) {
	eventID, rest, err = DecodeEventMetaPrefix(key)
	if err != nil {
		return 0, nil, err
	}
	if len(rest) != 1+size || rest[0] != mark {
		return 0, nil, fmt.Errorf("decode an event_meta key: the key is not a key %s", what)
	}
	return eventID, rest[1:], nil
}

// EventTenantStatsKey returns the event_entry tenant-stats key (0x00) for
// eventID and tenant.
func EventTenantStatsKey(eventID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {
	k, err := NewEventTenantKeys(eventID, tenant)
	if err != nil {
		return nil, err
	}
	return k.StatsKey(), nil
}

// IsEventTenantStatsKey reports whether key is a valid event_entry tenant-stats
// key (sub-mark 0x00).
func IsEventTenantStatsKey(key []byte) bool {
	_, _, err := DecodeEventTenantStatsKey(key)
	return err == nil
}

// DecodeEventTenantStatsKey reads a key created by EventTenantStatsKey.
func DecodeEventTenantStatsKey(key []byte) (eventID ids.ObjectID, tenant keyspace.Tenant, err error) {
	eventID, tenant, rest, err := cutEventEntryKey(key, eventTenantStatsMark, "of the counts of a tenant")
	if err != nil {
		return 0, keyspace.Tenant{}, err
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, fmt.Errorf("decode an event_entry key: the key has %d bytes after the mark of the counts of a tenant", len(rest))
	}
	return eventID, tenant, nil
}

// EventBySeqKey returns the event_entry key (0x01) for seq.
func EventBySeqKey(eventID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq) ([]byte, error) {
	key, err := eventEntryKey(eventID, tenant, eventBySeqMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(seq)), nil
}

// DecodeEventBySeqKey reads a key created by EventBySeqKey.
func DecodeEventBySeqKey(key []byte) (eventID ids.ObjectID, tenant keyspace.Tenant, seq ids.StreamSeq, err error) {
	eventID, tenant, rest, err := cutEventEntryKey(key, eventBySeqMark, "of an event by sequence number")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, err
	}
	if len(rest) != 8 {
		return 0, keyspace.Tenant{}, 0, fmt.Errorf("decode an event_entry key: the sequence number has %d bytes, want 8", len(rest))
	}
	return eventID, tenant, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// EventBySeqSpan returns the range of EventBySeq keys for eventID and tenant.
func EventBySeqSpan(eventID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return eventEntrySpan(eventID, tenant, eventBySeqMark)
}

// EventByEmittedAtKey returns the event_entry key (0x02) for emittedAt and seq.
func EventByEmittedAtKey(eventID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq) ([]byte, error) {
	key, err := eventEntryKey(eventID, tenant, eventByEmittedAtMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendTimeSeq(key, emittedAt, seq), nil
}

// DecodeEventByEmittedAtKey reads a key created by EventByEmittedAtKey.
func DecodeEventByEmittedAtKey(key []byte) (eventID ids.ObjectID, tenant keyspace.Tenant, emittedAt ids.EpochMicros, seq ids.StreamSeq, err error) {
	eventID, tenant, rest, err := cutEventEntryKey(key, eventByEmittedAtMark, "of an event by emitted_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	emittedAt, seq, err = keyenc.DecodeTimeSeq(rest, "of the events by emitted_at")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, 0, err
	}
	return eventID, tenant, emittedAt, seq, nil
}

// EventByEmittedAtSpan returns the range of EventByEmittedAt keys for eventID
// and tenant.
func EventByEmittedAtSpan(eventID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return eventEntrySpan(eventID, tenant, eventByEmittedAtMark)
}

// EventShardStatsKey returns the event_meta shard-stats key (0x00).
func EventShardStatsKey(eventID ids.ObjectID) []byte {
	return append(EventMetaPrefix(eventID), eventShardStatsMark)
}

// DecodeEventShardStatsKey reads a key created by EventShardStatsKey.
func DecodeEventShardStatsKey(key []byte) (eventID ids.ObjectID, err error) {
	eventID, _, err = cutEventMetaKey(key, eventShardStatsMark, 0, "of the counts of a shard")
	return eventID, err
}

// EventShardAgeKey returns the event_meta key (0x01) ordering tenants by their
// oldest event's emittedAt and seq.
func EventShardAgeKey(eventID ids.ObjectID, oldestEmittedAt ids.EpochMicros, oldestSeq ids.StreamSeq) []byte {
	return keyenc.AppendTimeSeq(append(EventMetaPrefix(eventID), eventShardAgeMark), oldestEmittedAt, oldestSeq)
}

// DecodeEventShardAgeKey reads a key created by EventShardAgeKey.
func DecodeEventShardAgeKey(key []byte) (eventID ids.ObjectID, oldestEmittedAt ids.EpochMicros, oldestSeq ids.StreamSeq, err error) {
	eventID, rest, err := cutEventMetaKey(key, eventShardAgeMark, 16, "of the oldest event of a tenant")
	if err != nil {
		return 0, 0, 0, err
	}
	oldestEmittedAt, oldestSeq, err = keyenc.DecodeTimeSeq(rest, "of the oldest events")
	if err != nil {
		return 0, 0, 0, err
	}
	return eventID, oldestEmittedAt, oldestSeq, nil
}

// EventShardAgeSpan returns the range of EventShardAge keys for eventID.
func EventShardAgeSpan(eventID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(append(EventMetaPrefix(eventID), eventShardAgeMark))
}

// EventShardMinPosKey returns the event_meta key (0x02) ordering tenants by
// their lowest live stream position. Its value is empty.
func EventShardMinPosKey(eventID ids.ObjectID, minLivePos ids.StreamPos, tenant keyspace.Tenant) ([]byte, error) {
	key := binary.BigEndian.AppendUint64(append(EventMetaPrefix(eventID), eventShardMinPosMark), uint64(minLivePos))
	key, err := keyenc.AppendTenant(key, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", keys.EventMeta.Name(), err)
	}
	return key, nil
}

// DecodeEventShardMinPosKey reads a key created by EventShardMinPosKey.
func DecodeEventShardMinPosKey(key []byte) (eventID ids.ObjectID, minLivePos ids.StreamPos, tenant keyspace.Tenant, err error) {
	eventID, rest, err := DecodeEventMetaPrefix(key)
	if err != nil {
		return 0, 0, keyspace.Tenant{}, err
	}
	if len(rest) < 1+8 || rest[0] != eventShardMinPosMark {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode an event_meta key: the key is not a key of the lowest position of a tenant")
	}
	minLivePos = ids.StreamPos(binary.BigEndian.Uint64(rest[1:9]))
	tenant, tail, err := keyenc.DecodeTenant(rest[9:])
	if err != nil {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode an event_meta key of the lowest position of a tenant: %w", err)
	}
	if len(tail) != 0 {
		return 0, 0, keyspace.Tenant{}, fmt.Errorf("decode an event_meta key of the lowest position of a tenant: the key has %d bytes after the tenant", len(tail))
	}
	return eventID, minLivePos, tenant, nil
}

// EventShardMinPosSpan returns the range of EventShardMinPos keys for eventID.
func EventShardMinPosSpan(eventID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(append(EventMetaPrefix(eventID), eventShardMinPosMark))
}

// EncodeEventTenantPart encodes tenant as stored in event_entry keys and
// EventShardAge values.
func EncodeEventTenantPart(tenant keyspace.Tenant) ([]byte, error) {
	v, err := keyenc.AppendTenant(nil, tenant)
	if err != nil {
		return nil, fmt.Errorf("encode the tenant part of a key of the kind %s: %w", keys.EventMeta.Name(), err)
	}
	return v, nil
}

// DecodeEventTenantPart reads a tenant part encoded by EncodeEventTenantPart.
func DecodeEventTenantPart(value []byte) (keyspace.Tenant, error) {
	tenant, rest, err := keyenc.DecodeTenant(value)
	if err != nil {
		return keyspace.Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: %w", keys.EventMeta.Name(), err)
	}
	if len(rest) != 0 {
		return keyspace.Tenant{}, fmt.Errorf("decode the tenant part of a key of the kind %s: the value has %d bytes after the tenant", keys.EventMeta.Name(), len(rest))
	}
	return tenant, nil
}

// EventTenantStats is the value of the event_entry tenant-stats key (0x00).
type EventTenantStats struct {
	Count           uint64
	Bytes           uint64
	OldestEmittedAt ids.EpochMicros
	OldestSeq       ids.StreamSeq
	MinLivePos      ids.StreamPos
	MaxStampLead    ids.DurationMicros
}

// EncodeEventTenantStats encodes s into its canonical 48-byte representation.
func EncodeEventTenantStats(s EventTenantStats) []byte {
	v := make([]byte, 0, EventTenantStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, s.Count)
	v = binary.BigEndian.AppendUint64(v, s.Bytes)
	v = keyenc.AppendTime(v, s.OldestEmittedAt)
	v = binary.BigEndian.AppendUint64(v, uint64(s.OldestSeq))
	v = binary.BigEndian.AppendUint64(v, uint64(s.MinLivePos))
	v = keyenc.AppendDuration(v, s.MaxStampLead)
	return v
}

// DecodeEventTenantStats decodes a value encoded by EncodeEventTenantStats.
func DecodeEventTenantStats(value []byte) (EventTenantStats, error) {
	if len(value) != EventTenantStatsValueSize {
		return EventTenantStats{}, fmt.Errorf("decode the event tenant stats value: it has %d bytes, want %d", len(value), EventTenantStatsValueSize)
	}
	return EventTenantStats{
		Count:           binary.BigEndian.Uint64(value[0:8]),
		Bytes:           binary.BigEndian.Uint64(value[8:16]),
		OldestEmittedAt: keyenc.DecodeTime(value[16:24]),
		OldestSeq:       ids.StreamSeq(binary.BigEndian.Uint64(value[24:32])),
		MinLivePos:      ids.StreamPos(binary.BigEndian.Uint64(value[32:40])),
		MaxStampLead:    keyenc.DecodeDuration(value[40:48]),
	}, nil
}

// EventBySeqValue is the value of an EventBySeq key (0x01).
type EventBySeqValue struct {
	Pos       ids.StreamPos
	Size      uint32
	Stamp     ids.Stamp
	EmittedAt ids.EpochMicros
}

// EncodeEventBySeqValue encodes v into its canonical 28-byte representation.
func EncodeEventBySeqValue(v EventBySeqValue) []byte {
	out := make([]byte, 0, EventBySeqValueSize)
	out = binary.BigEndian.AppendUint64(out, uint64(v.Pos))
	out = binary.BigEndian.AppendUint32(out, v.Size)
	out = keyenc.AppendStamp(out, v.Stamp)
	out = keyenc.AppendTime(out, v.EmittedAt)
	return out
}

// DecodeEventBySeqValue decodes a value encoded by EncodeEventBySeqValue.
func DecodeEventBySeqValue(value []byte) (EventBySeqValue, error) {
	if len(value) != EventBySeqValueSize {
		return EventBySeqValue{}, fmt.Errorf("decode the event by_seq value: it has %d bytes, want %d", len(value), EventBySeqValueSize)
	}
	return EventBySeqValue{
		Pos:       ids.StreamPos(binary.BigEndian.Uint64(value[0:8])),
		Size:      binary.BigEndian.Uint32(value[8:12]),
		Stamp:     keyenc.DecodeStamp(value[12:20]),
		EmittedAt: keyenc.DecodeTime(value[20:28]),
	}, nil
}

// EventByEmittedAtValue is the value of an EventByEmittedAt key (0x02).
type EventByEmittedAtValue struct {
	Pos  ids.StreamPos
	Size uint32
}

// EncodeEventByEmittedAtValue encodes v into its canonical 12-byte representation.
func EncodeEventByEmittedAtValue(v EventByEmittedAtValue) []byte {
	out := make([]byte, 0, EventByEmittedAtValueSize)
	out = binary.BigEndian.AppendUint64(out, uint64(v.Pos))
	out = binary.BigEndian.AppendUint32(out, v.Size)
	return out
}

// DecodeEventByEmittedAtValue decodes a value encoded by EncodeEventByEmittedAtValue.
func DecodeEventByEmittedAtValue(value []byte) (EventByEmittedAtValue, error) {
	if len(value) != EventByEmittedAtValueSize {
		return EventByEmittedAtValue{}, fmt.Errorf("decode the event by_emitted_at value: it has %d bytes, want %d", len(value), EventByEmittedAtValueSize)
	}
	return EventByEmittedAtValue{
		Pos:  ids.StreamPos(binary.BigEndian.Uint64(value[0:8])),
		Size: binary.BigEndian.Uint32(value[8:12]),
	}, nil
}

// EventShardStats is the value of the event_meta shard-stats key (0x00).
type EventShardStats struct {
	NextSeq ids.StreamSeq
	Count   uint64
	Bytes   uint64
}

// EncodeEventShardStats encodes s into its canonical 24-byte representation.
func EncodeEventShardStats(s EventShardStats) []byte {
	v := make([]byte, 0, EventShardStatsValueSize)
	v = binary.BigEndian.AppendUint64(v, uint64(s.NextSeq))
	v = binary.BigEndian.AppendUint64(v, s.Count)
	v = binary.BigEndian.AppendUint64(v, s.Bytes)
	return v
}

// DecodeEventShardStats decodes a value encoded by EncodeEventShardStats.
func DecodeEventShardStats(value []byte) (EventShardStats, error) {
	if len(value) != EventShardStatsValueSize {
		return EventShardStats{}, fmt.Errorf("decode the event shard stats value: it has %d bytes, want %d", len(value), EventShardStatsValueSize)
	}
	return EventShardStats{
		NextSeq: ids.StreamSeq(binary.BigEndian.Uint64(value[0:8])),
		Count:   binary.BigEndian.Uint64(value[8:16]),
		Bytes:   binary.BigEndian.Uint64(value[16:24]),
	}, nil
}
