// Package outboxkey encodes the keys and values of the outbox and inbox
// records for EMIT ASYNC INTO.
//
// # Names for errors and logs
//
// TargetIdent implements dberr.Named. Its string field is unexported and
// ParseTargetIdent accepts only 1..63 bytes of [a-z_][a-z0-9_]*, matching the
// catalog identifier rule (outboxkey sits under internal/format/keyspace and
// cannot import internal/queryprocessor/types). tools/msgcheck restricts
// ParseTargetIdent callers to internal/outbox and tests.
package outboxkey

import (
	"encoding/binary"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// The keys of the kinds outbox_meta, outbox_payload, inbox_dedup, and
// retired_dedup hold the events of EMIT ASYNC INTO: a sender shard holds
// each event until the receiver shard stored it, and the receiver shard
// remembers the events that it stored, so that a second delivery of an
// event stores nothing.
//
// The events of one sender tenant (or of the Global Shard) for one receiver
// tenant (or for the global Stream or Queue) and one target Stream or Queue
// are a group, OutboxGroup. A group delivers its events in the order of
// their positions, OutboxPos: the epoch of the ShardMap at the emit, the LSN
// of the entry of the emit, and the order of the emit in the entry.
//
// After its prefix, the tag and the tenant part of the sender, an
// outbox_meta key has one byte that says what it is. The bytes 0x01 and
// 0x03 up to 0x05 are the keys of the sender (OutboxSenderMetaSpan); 0x02
// is no kind of key:
//
//   - 0x01, the counts of the sender: prefix || 0x01. The value is an
//     OutboxStats.
//   - 0x03, one group of the sender: prefix || 0x03 || receiver || target.
//     The value is an OutboxGroupMeta.
//   - 0x04, one event of a group in the order of delivery: prefix || 0x04 ||
//     receiver || target || epoch || lsn || ordinal. The value is an
//     OutboxEntry.
//   - 0x05, the live events of the sender emitted in one hour: prefix ||
//     0x05 || hour. The value is a count.
//
// The bytes 0x10 up to 0x14 are the keys of the state of the delivery on the
// shard, under the prefix of no tenant (DecodeOutboxShardMetaKey):
//
//   - 0x10, the counts of the shard: prefix || 0x10. The value is an
//     OutboxStats.
//   - 0x11, the groups by the commit time of their oldest event: prefix ||
//     0x11 || oldest || sender || receiver || target. The value is empty.
//   - 0x12, the live events of the shard emitted in one hour: prefix ||
//     0x12 || hour. The value is a count, which stays at 0 until the
//     events of the hour are removed.
//   - 0x13, the groups by their receiver: prefix || 0x13 || receiver ||
//     target || sender. The value is empty.
//   - 0x14, the events that a receiver stored and whose records the
//     receiver has not retired yet: prefix || 0x14 || receiver || ack. The
//     value is an OutboxPendingRetire.
//
// An outbox_payload key is the tag || hour || sender || receiver || target
// || epoch || lsn || ordinal, where the hour is the hour of the emit. The
// value is an OutboxPayload. The events of an hour are one range, which a
// deletion of a range removes when the hour has no live event.
//
// After its prefix, the tag and the tenant part of the receiver, an
// inbox_dedup key has one byte too:
//
//   - 0x01, one event that the receiver stored: prefix || 0x01 || event ID.
//     The value is the commit time of the store.
//   - 0x02, the cutoff of DROP OUTBOX TO for the events of one sender
//     shard: prefix || 0x02 || target || shard ID, where the target is 0
//     for every target. The value is an OutboxCutoff.
//
// A retired_dedup key is the tag || hour || receiver || event ID, where the
// hour is the hour of the retirement. The value is the commit time of the
// store.
//
// The sender and the receiver are tenant parts, as an outbox_meta key has
// its prefix. A target, an epoch, an LSN, an ack, and an hour are 8 bytes,
// and an ordinal 4 bytes, in big endian order. A time in microseconds since
// the Unix epoch is 8 bytes in the encoding that keeps the order of the
// values in a key, and two's complement in big endian order in a value. A
// shard ID has the encoding of a string. A decoder refuses any other bytes,
// so that each key and each fixed value has one encoding.
//
// The values OutboxGroupMeta and OutboxPayload are Protobuf messages. Their
// encoders write the deterministic encoding. Their decoders skip the fields
// that they do not know, so that a build reads the values that a later
// build writes with more fields, and an encoding of what a decoder returns
// decodes to the same.

// The bytes after the prefix of a key of the kind outbox_meta.
const (
	outboxSenderStatsMark   byte = 0x01
	outboxGroupMark         byte = 0x03
	outboxEntryMark         byte = 0x04
	outboxSenderHourMark    byte = 0x05
	outboxSenderEnd         byte = 0x06
	outboxShardStatsMark    byte = 0x10
	outboxGroupAgeMark      byte = 0x11
	outboxHourRefMark       byte = 0x12
	outboxDestIndexMark     byte = 0x13
	outboxPendingRetireMark byte = 0x14
)

// The bytes after the prefix of a key of the kind inbox_dedup.
const (
	inboxEventMark  byte = 0x01
	inboxCutoffMark byte = 0x02
)

// The sizes of the fixed values of the keys of EMIT ASYNC INTO.
const (
	OutboxStatsSize     = 16
	OutboxEntrySize     = 8 + 8 + 16 + 4
	OutboxCountSize     = 8
	outboxCutoffSize    = 16
	outboxRetireIDsFrom = 8
	outboxPosSize       = 8 + 8 + 4
)

// MicrosPerHour is the number of microseconds in an hour, the width of the
// hours of the keys of the kinds outbox_payload and retired_dedup.
const MicrosPerHour = 3_600_000_000

// OutboxHour returns the hour of a stamp in microseconds since the Unix
// epoch: the hours since the epoch. A stamp before the epoch has no hour, and
// ok is false.
func OutboxHour(stamp ids.Stamp) (hour HourBucket, ok bool) {
	if stamp < 0 {
		return 0, false
	}
	return HourBucket(uint64(stamp) / MicrosPerHour), true
}

// OutboxPos is the position of an event in the order of delivery of its
// group: the epoch of the ShardMap at the emit, the LSN of the entry of the
// emit, and the order of the emit among the emits of that entry.
type OutboxPos struct {
	OriginShardMapEpoch ids.ShardMapEpoch
	SourceLSN           logentry.LSN
	EmitOrdinal         uint32
}

// OutboxGroup is a group of events of EMIT ASYNC INTO: the events of the
// sender Src for the receiver Dst and the target Stream or Queue Target.
// NoTenant is the Global Shard as a sender, and the global Stream or Queue
// as a receiver.
type OutboxGroup struct {
	Src, Dst keyspace.Tenant
	Target   ids.ObjectID
}

// OutboxMetaKind says what a key of the kind outbox_meta is.
type OutboxMetaKind uint8

// The kinds of the keys of the kind outbox_meta.
const (
	// OutboxSenderStats is the counts of a sender.
	OutboxSenderStats OutboxMetaKind = OutboxMetaKind(outboxSenderStatsMark)
	// OutboxGroupStats is one group of a sender.
	OutboxGroupStats OutboxMetaKind = OutboxMetaKind(outboxGroupMark)
	// OutboxEntryKind is one event of a group.
	OutboxEntryKind OutboxMetaKind = OutboxMetaKind(outboxEntryMark)
	// OutboxSenderHourCount is the live events of a sender in one hour.
	OutboxSenderHourCount OutboxMetaKind = OutboxMetaKind(outboxSenderHourMark)
	// OutboxShardStats is the counts of the shard.
	OutboxShardStats OutboxMetaKind = OutboxMetaKind(outboxShardStatsMark)
	// OutboxGroupAge is a group by the commit time of its oldest event.
	OutboxGroupAge OutboxMetaKind = OutboxMetaKind(outboxGroupAgeMark)
	// OutboxHourRefCount is the live events of the shard in one hour.
	OutboxHourRefCount OutboxMetaKind = OutboxMetaKind(outboxHourRefMark)
	// OutboxDestIndex is a group by its receiver.
	OutboxDestIndex OutboxMetaKind = OutboxMetaKind(outboxDestIndexMark)
	// OutboxPendingRetire is the events that a receiver stored and has
	// not retired yet.
	OutboxPendingRetire OutboxMetaKind = OutboxMetaKind(outboxPendingRetireMark)
)

// OutboxMetaKey is a key of the kind outbox_meta, as DecodeOutboxMetaKey
// reads it. Kind says which fields it has: Group.Src for each key of a
// sender; Group for OutboxGroupStats,
// OutboxGroupAge, and OutboxDestIndex; Group and Pos for OutboxEntryKind;
// Hour for OutboxSenderHourCount and OutboxHourRefCount; OldestMicros for
// OutboxGroupAge; Group.Dst and AckLSN for OutboxPendingRetire.
type OutboxMetaKey struct {
	Kind         OutboxMetaKind
	Group        OutboxGroup
	Pos          OutboxPos
	Hour         HourBucket
	OldestMicros ids.Stamp
	AckLSN       logentry.LSN
}

// outboxMetaKey returns the prefix of the outbox_meta keys of the tenant,
// with mark after it.
func outboxMetaKey(tenant keyspace.Tenant, mark byte) ([]byte, error) {
	prefix, err := OutboxMetaPrefix(tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

// outboxNoTenantPrefix returns the prefix of the outbox_meta keys with no
// tenant: the keys of the Global Shard as a sender, and of the state of the
// shard.
func outboxNoTenantPrefix() []byte {
	return append(keys.OutboxMeta.Tag(), keyenc.NoTenantMarker[0], keyenc.NoTenantMarker[1])
}

// outboxShardKey returns the prefix of the outbox_meta keys of the state of
// the shard, with mark after it.
func outboxShardKey(mark byte) []byte { return append(outboxNoTenantPrefix(), mark) }

// appendOutboxTenants appends the tenant parts of tenants to key.
func appendOutboxTenants(key []byte, tenants ...keyspace.Tenant) ([]byte, error) {
	var err error
	for _, t := range tenants {
		if key, err = keyenc.AppendTenant(key, t); err != nil {
			return nil, fmt.Errorf("encode a key of EMIT ASYNC INTO: %w", err)
		}
	}
	return key, nil
}

// appendOutboxPos appends the position pos to key.
func appendOutboxPos(key []byte, pos OutboxPos) []byte {
	key = binary.BigEndian.AppendUint64(key, uint64(pos.OriginShardMapEpoch))
	key = binary.BigEndian.AppendUint64(key, uint64(pos.SourceLSN))
	return binary.BigEndian.AppendUint32(key, pos.EmitOrdinal)
}

// OutboxSenderMetaSpan returns the range of the outbox_meta keys of the
// senders of scope: of one tenant, of the Global Shard for NoTenant, or of
// the tenants of a tenant type in a bucket range. The range of no tenant
// holds no key of the state of the shard. It fails for AllTenants, whose
// keys of the senders are not one range.
func OutboxSenderMetaSpan(scope keyspace.Scope) (keyspace.Span, error) {
	if scope.IsAllTenants() {
		return keyspace.Span{}, fmt.Errorf("encode the range of the outbox_meta keys of the senders: the keys of every tenant are not one range")
	}
	tenant, ok := scope.Tenant()
	if !ok {
		return OutboxMetaSpan(scope)
	}
	prefix, err := OutboxMetaPrefix(tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.MarkSpan(prefix, outboxSenderStatsMark, outboxSenderEnd), nil
}

// OutboxShardMetaSpan returns the range of the outbox_meta keys of the
// state of the delivery on the shard, which DecodeOutboxShardMetaKey reads.
// Each shard that sends events has these keys under the same bytes.
func OutboxShardMetaSpan() keyspace.Span {
	return keyenc.MarkSpan(outboxNoTenantPrefix(), outboxShardStatsMark, outboxPendingRetireMark+1)
}

// OutboxSenderStatsKey returns the key of the counts of the sender src.
func OutboxSenderStatsKey(src keyspace.Tenant) ([]byte, error) {
	return outboxMetaKey(src, outboxSenderStatsMark)
}

// OutboxGroupKey returns the key of the group g.
func OutboxGroupKey(g OutboxGroup) ([]byte, error) {
	key, err := outboxMetaKey(g.Src, outboxGroupMark)
	if err != nil {
		return nil, err
	}
	key, err = appendOutboxTenants(key, g.Dst)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(g.Target)), nil
}

// OutboxGroupSpan returns the range of the keys of the groups of the
// sender src, in the order of their receivers and targets.
func OutboxGroupSpan(src keyspace.Tenant) (keyspace.Span, error) {
	key, err := outboxMetaKey(src, outboxGroupMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// outboxEntryPrefix returns the prefix of the keys of the events of the
// group g.
func outboxEntryPrefix(g OutboxGroup) ([]byte, error) {
	key, err := outboxMetaKey(g.Src, outboxEntryMark)
	if err != nil {
		return nil, err
	}
	key, err = appendOutboxTenants(key, g.Dst)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(g.Target)), nil
}

// OutboxEntryKey returns the key of the event at pos of the group g.
func OutboxEntryKey(g OutboxGroup, pos OutboxPos) ([]byte, error) {
	key, err := outboxEntryPrefix(g)
	if err != nil {
		return nil, err
	}
	return appendOutboxPos(key, pos), nil
}

// OutboxEntrySpan returns the range of the keys of the events of the group
// g, in the order of delivery.
func OutboxEntrySpan(g OutboxGroup) (keyspace.Span, error) {
	key, err := outboxEntryPrefix(g)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// OutboxSenderHourKey returns the key of the count of the live events of
// the sender src emitted in the hour hour.
func OutboxSenderHourKey(src keyspace.Tenant, hour HourBucket) ([]byte, error) {
	key, err := outboxMetaKey(src, outboxSenderHourMark)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(hour)), nil
}

// OutboxSenderHourSpan returns the range of the keys of the counts of the
// live events of the sender src by the hour of their emit, in the order of
// the hours.
func OutboxSenderHourSpan(src keyspace.Tenant) (keyspace.Span, error) {
	key, err := outboxMetaKey(src, outboxSenderHourMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// OutboxShardStatsKey returns the key of the counts of the shard.
func OutboxShardStatsKey() []byte { return outboxShardKey(outboxShardStatsMark) }

// OutboxGroupAgeKey returns the key of the group g, whose oldest event was
// committed at oldestMicros, in the order of that stamp.
func OutboxGroupAgeKey(oldestMicros ids.Stamp, g OutboxGroup) ([]byte, error) {
	key, err := appendOutboxTenants(keyenc.AppendInt64Of(outboxShardKey(outboxGroupAgeMark), oldestMicros), g.Src, g.Dst)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(g.Target)), nil
}

// OutboxGroupAgeFrom returns the first key of the groups of the shard whose
// oldest event was committed at stamp or later, in the order of
// OutboxGroupAgeSpan.
func OutboxGroupAgeFrom(stamp ids.Stamp) []byte {
	return keyenc.AppendInt64Of(outboxShardKey(outboxGroupAgeMark), stamp)
}

// OutboxGroupAgeSpan returns the range of the keys of the groups of the
// shard by the commit time of their oldest event, oldest first.
func OutboxGroupAgeSpan() keyspace.Span { return keyenc.PrefixSpan(outboxShardKey(outboxGroupAgeMark)) }

// OutboxHourRefKey returns the key of the count of the live events of the
// shard emitted in the hour hour.
func OutboxHourRefKey(hour HourBucket) []byte {
	return binary.BigEndian.AppendUint64(outboxShardKey(outboxHourRefMark), uint64(hour))
}

// OutboxHourRefSpan returns the range of the keys of the counts of the
// hours of the shard, earliest first.
func OutboxHourRefSpan() keyspace.Span { return keyenc.PrefixSpan(outboxShardKey(outboxHourRefMark)) }

// OutboxDestIndexKey returns the key of the group g by its receiver.
func OutboxDestIndexKey(g OutboxGroup) ([]byte, error) {
	key, err := appendOutboxTenants(outboxShardKey(outboxDestIndexMark), g.Dst)
	if err != nil {
		return nil, err
	}
	return appendOutboxTenants(binary.BigEndian.AppendUint64(key, uint64(g.Target)), g.Src)
}

// OutboxDestIndexSpan returns the range of the keys of the groups of the
// shard for the receiver dst.
func OutboxDestIndexSpan(dst keyspace.Tenant) (keyspace.Span, error) {
	key, err := appendOutboxTenants(outboxShardKey(outboxDestIndexMark), dst)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// OutboxDestIndexAllSpan returns the range of the keys of every group of
// the shard by its receiver.
func OutboxDestIndexAllSpan() keyspace.Span {
	return keyenc.PrefixSpan(outboxShardKey(outboxDestIndexMark))
}

// OutboxPendingRetireKey returns the key of the events that the receiver dst
// stored and that the entry at ackLSN removed from the sender.
func OutboxPendingRetireKey(dst keyspace.Tenant, ackLSN logentry.LSN) ([]byte, error) {
	key, err := appendOutboxTenants(outboxShardKey(outboxPendingRetireMark), dst)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(key, uint64(ackLSN)), nil
}

// OutboxPendingRetireSpan returns the range of the keys of the events whose
// records the receivers have not retired yet.
func OutboxPendingRetireSpan() keyspace.Span {
	return keyenc.PrefixSpan(outboxShardKey(outboxPendingRetireMark))
}

// decodeOutboxTenant reads a tenant part at the start of src.
func decodeOutboxTenant(src []byte, what string) (keyspace.Tenant, []byte, error) {
	t, rest, err := keyenc.DecodeTenant(src)
	if err != nil {
		return keyspace.Tenant{}, nil, fmt.Errorf("decode the %s of a key of EMIT ASYNC INTO: %w", what, err)
	}
	return t, rest, nil
}

// cutFixed reads n bytes at the start of src.
func cutFixed(src []byte, n int, what string) ([]byte, []byte, error) {
	if len(src) < n {
		return nil, nil, fmt.Errorf("decode the %s of a key of EMIT ASYNC INTO: the key has %d bytes for it, want %d", what, len(src), n)
	}
	return src[:n], src[n:], nil
}

// decodeOutboxPos reads a position at the start of src.
func decodeOutboxPos(src []byte) (OutboxPos, []byte, error) {
	b, rest, err := cutFixed(src, outboxPosSize, "position")
	if err != nil {
		return OutboxPos{}, nil, err
	}
	return OutboxPos{
		OriginShardMapEpoch: ids.ShardMapEpoch(binary.BigEndian.Uint64(b[:8])),
		SourceLSN:           logentry.LSN(binary.BigEndian.Uint64(b[8:16])),
		EmitOrdinal:         binary.BigEndian.Uint32(b[16:]),
	}, rest, nil
}

// decodeUint64 reads 8 bytes in big endian order at the start of src.
func decodeUint64(src []byte, what string) (uint64, []byte, error) {
	b, rest, err := cutFixed(src, 8, what)
	if err != nil {
		return 0, nil, err
	}
	return binary.BigEndian.Uint64(b), rest, nil
}

// decodeTarget reads the object ID of the target of a group: 8 bytes in big
// endian order at the start of src.
func decodeTarget(src []byte) (ids.ObjectID, []byte, error) {
	v, rest, err := decodeUint64(src, "target")
	return ids.ObjectID(v), rest, err
}

// noRest fails when a key has bytes after its last part.
func noRest(rest []byte, what string) error {
	if len(rest) != 0 {
		return fmt.Errorf("decode %s: the key has %d bytes after its last part", what, len(rest))
	}
	return nil
}

// DecodeOutboxMetaKey reads a key of the kind outbox_meta that a function
// of this file made. It fails on any other bytes, and on a key of the state
// of the shard with the prefix of a tenant.
func DecodeOutboxMetaKey(key []byte) (OutboxMetaKey, error) {
	src, rest, err := DecodeOutboxMetaPrefix(key)
	if err != nil {
		return OutboxMetaKey{}, err
	}
	if len(rest) == 0 {
		return OutboxMetaKey{}, fmt.Errorf("decode an outbox_meta key: the key ends after its tenant part")
	}
	k := OutboxMetaKey{Kind: OutboxMetaKind(rest[0])}
	rest = rest[1:]
	switch k.Kind {
	case OutboxSenderStats, OutboxShardStats:
		k.Group.Src = src
	case OutboxGroupStats, OutboxEntryKind:
		k.Group.Src = src
		if k.Group.Dst, rest, err = decodeOutboxTenant(rest, "receiver"); err != nil {
			break
		}
		if k.Group.Target, rest, err = decodeTarget(rest); err != nil || k.Kind == OutboxGroupStats {
			break
		}
		k.Pos, rest, err = decodeOutboxPos(rest)
	case OutboxSenderHourCount, OutboxHourRefCount:
		k.Group.Src = src
		var hour uint64
		hour, rest, err = decodeUint64(rest, "hour")
		k.Hour = HourBucket(hour)
	case OutboxGroupAge:
		if k.OldestMicros, rest, err = keyenc.DecodeStampKey(rest); err != nil {
			break
		}
		if k.Group.Src, rest, err = decodeOutboxTenant(rest, "sender"); err != nil {
			break
		}
		if k.Group.Dst, rest, err = decodeOutboxTenant(rest, "receiver"); err != nil {
			break
		}
		k.Group.Target, rest, err = decodeTarget(rest)
	case OutboxDestIndex:
		if k.Group.Dst, rest, err = decodeOutboxTenant(rest, "receiver"); err != nil {
			break
		}
		if k.Group.Target, rest, err = decodeTarget(rest); err != nil {
			break
		}
		k.Group.Src, rest, err = decodeOutboxTenant(rest, "sender")
	case OutboxPendingRetire:
		if k.Group.Dst, rest, err = decodeOutboxTenant(rest, "receiver"); err != nil {
			break
		}
		var ackLSN uint64
		ackLSN, rest, err = decodeUint64(rest, "LSN of the ack")
		k.AckLSN = logentry.LSN(ackLSN)
	default:
		return OutboxMetaKey{}, fmt.Errorf("decode an outbox_meta key: the byte %#02x after the tenant part is no kind of key", byte(k.Kind))
	}
	if err != nil {
		return OutboxMetaKey{}, err
	}
	if k.Kind != OutboxSenderStats && k.Kind != OutboxGroupStats && k.Kind != OutboxEntryKind && k.Kind != OutboxSenderHourCount && src.HasTenant() {
		return OutboxMetaKey{}, fmt.Errorf("decode an outbox_meta key: the key of the kind %#02x has the prefix of a tenant", byte(k.Kind))
	}
	if err := noRest(rest, "an outbox_meta key"); err != nil {
		return OutboxMetaKey{}, err
	}
	return k, nil
}

// DecodeOutboxShardMetaKey reads a key of the state of the delivery on the
// shard: an outbox_meta key of the kind OutboxShardStats, OutboxGroupAge,
// OutboxHourRefCount, OutboxDestIndex, or OutboxPendingRetire. Each shard
// that sends events keeps these keys under the same prefix of no tenant. It
// fails on any other key.
func DecodeOutboxShardMetaKey(key []byte) (OutboxMetaKey, error) {
	k, err := DecodeOutboxMetaKey(key)
	if err != nil {
		return OutboxMetaKey{}, err
	}
	if byte(k.Kind) < outboxShardStatsMark {
		return OutboxMetaKey{}, fmt.Errorf("decode an outbox_meta key of the state of the shard: the key of the kind %#02x is a key of a sender", byte(k.Kind))
	}
	return k, nil
}

// EncodeOutboxMetaKey returns the key that DecodeOutboxMetaKey reads as k.
func EncodeOutboxMetaKey(k OutboxMetaKey) ([]byte, error) {
	switch k.Kind {
	case OutboxSenderStats:
		return OutboxSenderStatsKey(k.Group.Src)
	case OutboxGroupStats:
		return OutboxGroupKey(k.Group)
	case OutboxEntryKind:
		return OutboxEntryKey(k.Group, k.Pos)
	case OutboxSenderHourCount:
		return OutboxSenderHourKey(k.Group.Src, k.Hour)
	case OutboxShardStats:
		return OutboxShardStatsKey(), nil
	case OutboxGroupAge:
		return OutboxGroupAgeKey(k.OldestMicros, k.Group)
	case OutboxHourRefCount:
		return OutboxHourRefKey(k.Hour), nil
	case OutboxDestIndex:
		return OutboxDestIndexKey(k.Group)
	case OutboxPendingRetire:
		return OutboxPendingRetireKey(k.Group.Dst, k.AckLSN)
	}
	return nil, fmt.Errorf("encode an outbox_meta key: %#02x is no kind of key", byte(k.Kind))
}

// OutboxPayloadKey returns the key of the payload of the event at pos of
// the group g, emitted in the hour hour.
func OutboxPayloadKey(hour HourBucket, g OutboxGroup, pos OutboxPos) ([]byte, error) {
	key, err := OutboxPayloadPrefix(uint64(hour), g.Src)
	if err != nil {
		return nil, err
	}
	key, err = appendOutboxTenants(key, g.Dst)
	if err != nil {
		return nil, err
	}
	return appendOutboxPos(binary.BigEndian.AppendUint64(key, uint64(g.Target)), pos), nil
}

// OutboxPayloadGroupHourSpan returns the range of the keys of the payloads
// of the events of the group g emitted in the hour hour, in the order of
// delivery.
func OutboxPayloadGroupHourSpan(hour HourBucket, g OutboxGroup) (keyspace.Span, error) {
	key, err := OutboxPayloadPrefix(uint64(hour), g.Src)
	if err != nil {
		return keyspace.Span{}, err
	}
	key, err = appendOutboxTenants(key, g.Dst)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(binary.BigEndian.AppendUint64(key, uint64(g.Target))), nil
}

// DecodeOutboxPayloadKey reads a key that OutboxPayloadKey made.
func DecodeOutboxPayloadKey(key []byte) (hour HourBucket, g OutboxGroup, pos OutboxPos, err error) {
	var rest []byte
	var rawHour uint64
	rawHour, g.Src, rest, err = DecodeOutboxPayloadPrefix(key)
	if err != nil {
		return 0, OutboxGroup{}, OutboxPos{}, err
	}
	hour = HourBucket(rawHour)
	if g.Dst, rest, err = decodeOutboxTenant(rest, "receiver"); err != nil {
		return 0, OutboxGroup{}, OutboxPos{}, err
	}
	if g.Target, rest, err = decodeTarget(rest); err != nil {
		return 0, OutboxGroup{}, OutboxPos{}, err
	}
	if pos, rest, err = decodeOutboxPos(rest); err != nil {
		return 0, OutboxGroup{}, OutboxPos{}, err
	}
	if err := noRest(rest, "an outbox_payload key"); err != nil {
		return 0, OutboxGroup{}, OutboxPos{}, err
	}
	return hour, g, pos, nil
}

// inboxDedupKey returns the prefix of the inbox_dedup keys of the receiver
// dst, with mark after it.
func inboxDedupKey(dst keyspace.Tenant, mark byte) ([]byte, error) {
	prefix, err := InboxDedupPrefix(dst)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

// InboxDedupEventKey returns the key of the record that the receiver dst
// stored the event eventID.
func InboxDedupEventKey(dst keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	key, err := inboxDedupKey(dst, inboxEventMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// InboxDedupEventSpan returns the range of the keys of the records of the
// events that the receiver dst stored.
func InboxDedupEventSpan(dst keyspace.Tenant) (keyspace.Span, error) {
	key, err := inboxDedupKey(dst, inboxEventMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// InboxDedupCutoffKey returns the key of the cutoff of the receiver dst for
// the events of the sender shard originShardID to the target, or to every
// target for 0.
func InboxDedupCutoffKey(dst keyspace.Tenant, target ids.ObjectID, originShardID ids.ShardID) ([]byte, error) {
	key, err := inboxDedupKey(dst, inboxCutoffMark)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendString(binary.BigEndian.AppendUint64(key, uint64(target)), string(originShardID)), nil
}

// InboxDedupCutoffSpan returns the range of the keys of the cutoffs of the
// receiver dst.
func InboxDedupCutoffSpan(dst keyspace.Tenant) (keyspace.Span, error) {
	key, err := inboxDedupKey(dst, inboxCutoffMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// InboxDedupKey is a key of the kind inbox_dedup, as DecodeInboxDedupKey
// reads it: the record of the event EventID of the receiver Dst, or, when
// Cutoff is true, the cutoff of Dst for the events of the sender shard
// OriginShardID to the target Target.
type InboxDedupKey struct {
	Dst           keyspace.Tenant
	Cutoff        bool
	EventID       [16]byte
	Target        ids.ObjectID
	OriginShardID ids.ShardID
}

// DecodeInboxDedupKey reads a key that InboxDedupEventKey or
// InboxDedupCutoffKey made.
func DecodeInboxDedupKey(key []byte) (InboxDedupKey, error) {
	dst, rest, err := DecodeInboxDedupPrefix(key)
	if err != nil {
		return InboxDedupKey{}, err
	}
	if len(rest) == 0 {
		return InboxDedupKey{}, fmt.Errorf("decode an inbox_dedup key: the key ends after its tenant part")
	}
	k := InboxDedupKey{Dst: dst}
	mark := rest[0]
	rest = rest[1:]
	switch mark {
	case inboxEventMark:
		var id []byte
		if id, rest, err = cutFixed(rest, 16, "event ID"); err != nil {
			return InboxDedupKey{}, err
		}
		k.EventID = [16]byte(id)
	case inboxCutoffMark:
		k.Cutoff = true
		if k.Target, rest, err = decodeTarget(rest); err != nil {
			return InboxDedupKey{}, err
		}
		var shardID string
		if shardID, rest, err = keyenc.DecodeString(rest); err != nil {
			return InboxDedupKey{}, fmt.Errorf("decode the shard ID of an inbox_dedup key: %w", err)
		}
		k.OriginShardID = ids.ShardID(shardID)
	default:
		return InboxDedupKey{}, fmt.Errorf("decode an inbox_dedup key: the byte %#02x after the tenant part is no kind of key", mark)
	}
	if err := noRest(rest, "an inbox_dedup key"); err != nil {
		return InboxDedupKey{}, err
	}
	return k, nil
}

// RetiredDedupKey returns the key of the record that the receiver dst
// stored the event eventID, retired in the hour hour.
func RetiredDedupKey(hour HourBucket, dst keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	key, err := RetiredDedupPrefix(uint64(hour), dst)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeRetiredDedupKey reads a key that RetiredDedupKey made.
func DecodeRetiredDedupKey(key []byte) (hour HourBucket, dst keyspace.Tenant, eventID [16]byte, err error) {
	rawHour, dst, rest, err := DecodeRetiredDedupPrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, [16]byte{}, err
	}
	id, rest, err := cutFixed(rest, 16, "event ID")
	if err != nil {
		return 0, keyspace.Tenant{}, [16]byte{}, err
	}
	if err := noRest(rest, "a retired_dedup key"); err != nil {
		return 0, keyspace.Tenant{}, [16]byte{}, err
	}
	return HourBucket(rawHour), dst, [16]byte(id), nil
}

// OutboxStats is the counts of events of EMIT ASYNC INTO that wait for
// delivery: the number of the events, and the sum of their retained sizes
// in bytes.
type OutboxStats struct {
	Count, Bytes uint64
}

// EncodeOutboxStats returns the value of a key of counts.
func EncodeOutboxStats(s OutboxStats) []byte {
	v := make([]byte, 0, OutboxStatsSize)
	v = binary.BigEndian.AppendUint64(v, s.Count)
	return binary.BigEndian.AppendUint64(v, s.Bytes)
}

// DecodeOutboxStats reads a value that EncodeOutboxStats made.
func DecodeOutboxStats(value []byte) (OutboxStats, error) {
	if len(value) != OutboxStatsSize {
		return OutboxStats{}, fmt.Errorf("decode the counts of EMIT ASYNC INTO: the value has %d bytes, want %d", len(value), OutboxStatsSize)
	}
	return OutboxStats{Count: binary.BigEndian.Uint64(value[:8]), Bytes: binary.BigEndian.Uint64(value[8:])}, nil
}

// EncodeOutboxCount returns the value of a key of a count of the live
// events of an hour.
func EncodeOutboxCount(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }

// DecodeOutboxCount reads a value that EncodeOutboxCount made.
func DecodeOutboxCount(value []byte) (uint64, error) {
	if len(value) != OutboxCountSize {
		return 0, fmt.Errorf("decode a count of EMIT ASYNC INTO: the value has %d bytes, want %d", len(value), OutboxCountSize)
	}
	return binary.BigEndian.Uint64(value), nil
}

// EncodeDedupCommittedAt returns the value of an inbox_dedup key of an event
// or of a retired_dedup key: the stamp of the store of the event, in
// microseconds since the Unix epoch.
func EncodeDedupCommittedAt(stamp ids.Stamp) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(stamp))
}

// DecodeDedupCommittedAt reads a value that EncodeDedupCommittedAt made.
func DecodeDedupCommittedAt(value []byte) (ids.Stamp, error) {
	if len(value) != 8 {
		return 0, fmt.Errorf("decode the commit time of a stored event: the value has %d bytes, want 8", len(value))
	}
	return ids.Stamp(binary.BigEndian.Uint64(value)), nil
}

// OutboxEntry is the value of the key of one event of a group: the hour of
// the emit, the stamp of the emit in microseconds since the Unix epoch, the
// event ID, and the retained size of the event in bytes, which the limits of
// the group and of the sender count.
type OutboxEntry struct {
	EmitHour        HourBucket
	EmittedAtMicros ids.Stamp
	EventID         [16]byte
	RetainedSize    uint32
}

// EncodeOutboxEntry returns the value of the key of an event of a group.
func EncodeOutboxEntry(e OutboxEntry) []byte {
	v := make([]byte, 0, OutboxEntrySize)
	v = binary.BigEndian.AppendUint64(v, uint64(e.EmitHour))
	v = binary.BigEndian.AppendUint64(v, uint64(e.EmittedAtMicros))
	v = append(v, e.EventID[:]...)
	return binary.BigEndian.AppendUint32(v, e.RetainedSize)
}

// DecodeOutboxEntry reads a value that EncodeOutboxEntry made. It fails
// when the hour is not the hour of the stamp.
func DecodeOutboxEntry(value []byte) (OutboxEntry, error) {
	if len(value) != OutboxEntrySize {
		return OutboxEntry{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: the value has %d bytes, want %d", len(value), OutboxEntrySize)
	}
	e := OutboxEntry{
		EmitHour:        HourBucket(binary.BigEndian.Uint64(value[:8])),
		EmittedAtMicros: ids.Stamp(binary.BigEndian.Uint64(value[8:16])),
		EventID:         [16]byte(value[16:32]),
		RetainedSize:    binary.BigEndian.Uint32(value[32:]),
	}
	if hour, ok := OutboxHour(e.EmittedAtMicros); !ok || hour != e.EmitHour {
		return OutboxEntry{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: the hour %d is not the hour of the commit time %d", e.EmitHour, e.EmittedAtMicros)
	}
	return e, nil
}

// OutboxCutoff is the value of the key of a cutoff of DROP OUTBOX TO: the
// position up to which the receiver drops the events of one sender shard.
type OutboxCutoff struct {
	Epoch ids.ShardMapEpoch
	LSN   logentry.LSN
}

// Covers reports whether the cutoff c covers the position p: the epoch of
// p is before c.Epoch, or is c.Epoch with an LSN at or before c.LSN.
func (c OutboxCutoff) Covers(p OutboxPos) bool {
	return p.OriginShardMapEpoch < c.Epoch || (p.OriginShardMapEpoch == c.Epoch && p.SourceLSN <= c.LSN)
}

// Later returns the later of the cutoffs c and d.
func (c OutboxCutoff) Later(d OutboxCutoff) OutboxCutoff {
	if d.Epoch > c.Epoch || (d.Epoch == c.Epoch && d.LSN > c.LSN) {
		return d
	}
	return c
}

// EncodeOutboxCutoff returns the value of the key of a cutoff.
func EncodeOutboxCutoff(c OutboxCutoff) []byte {
	v := make([]byte, 0, outboxCutoffSize)
	v = binary.BigEndian.AppendUint64(v, uint64(c.Epoch))
	return binary.BigEndian.AppendUint64(v, uint64(c.LSN))
}

// DecodeOutboxCutoff reads a value that EncodeOutboxCutoff made.
func DecodeOutboxCutoff(value []byte) (OutboxCutoff, error) {
	if len(value) != outboxCutoffSize {
		return OutboxCutoff{}, fmt.Errorf("decode a cutoff of DROP OUTBOX: the value has %d bytes, want %d", len(value), outboxCutoffSize)
	}
	return OutboxCutoff{Epoch: ids.ShardMapEpoch(binary.BigEndian.Uint64(value[:8])), LSN: logentry.LSN(binary.BigEndian.Uint64(value[8:]))}, nil
}

// OutboxRetire is the value of the key of the events that a receiver
// stored and whose records it has not retired yet: the commit time of the
// entry that removed them from the sender, in microseconds since the Unix
// epoch, and their event IDs.
type OutboxRetire struct {
	AckTimeMicros ids.Stamp
	EventIDs      [][16]byte
}

// EncodeOutboxRetire returns the value of a key of the kind
// OutboxPendingRetire. It fails when r has no event ID.
func EncodeOutboxRetire(r OutboxRetire) ([]byte, error) {
	if len(r.EventIDs) == 0 {
		return nil, fmt.Errorf("encode the events to retire: there is no event")
	}
	v := make([]byte, 0, outboxRetireIDsFrom+16*len(r.EventIDs))
	v = binary.BigEndian.AppendUint64(v, uint64(r.AckTimeMicros))
	for _, id := range r.EventIDs {
		v = append(v, id[:]...)
	}
	return v, nil
}

// DecodeOutboxRetire reads a value that EncodeOutboxRetire made.
func DecodeOutboxRetire(value []byte) (OutboxRetire, error) {
	if len(value) < outboxRetireIDsFrom+16 || (len(value)-outboxRetireIDsFrom)%16 != 0 {
		return OutboxRetire{}, fmt.Errorf("decode the events to retire: the value has %d bytes, want 8 and then one or more event IDs of 16 bytes", len(value))
	}
	r := OutboxRetire{AckTimeMicros: ids.Stamp(binary.BigEndian.Uint64(value[:8]))}
	ids := value[outboxRetireIDsFrom:]
	r.EventIDs = make([][16]byte, len(ids)/16)
	for i := range r.EventIDs {
		r.EventIDs[i] = [16]byte(ids[16*i:])
	}
	return r, nil
}

// OutboxTargetKind is the kind of the target of a group.
type OutboxTargetKind uint8

// The kinds of the targets.
const (
	OutboxTargetStream OutboxTargetKind = iota + 1
	OutboxTargetQueue
)

// OutboxGroupMeta is the value of the key of a group: the number of its
// events and the sum of their retained sizes, the commit time of its oldest
// event in microseconds since the Unix epoch, and the kind, the namespace,
// and the name of its target when its first event was emitted.
type OutboxGroupMeta struct {
	PendingCount, PendingBytes uint64
	OldestEmittedAtMicros      ids.Stamp
	TargetKind                 OutboxTargetKind
	TargetSchema, TargetName   string
}

// TargetIdent is a validated catalog identifier segment (namespace or object
// name) for errors and logs. Its string field is unexported and
// ParseTargetIdent accepts only 1..63 bytes of [a-z_][a-z0-9_]*.
type TargetIdent struct {
	s string
}

// ParseTargetIdent validates name as a catalog identifier segment: 1 to 63
// bytes of lowercase ASCII letters, digits, and '_', with a letter or '_'
// first.
func ParseTargetIdent(name string) (TargetIdent, bool) {
	if len(name) == 0 || len(name) > 63 {
		return TargetIdent{}, false
	}
	for i := range len(name) {
		c := name[i]
		ok := ('a' <= c && c <= 'z') || c == '_' || (i > 0 && '0' <= c && c <= '9')
		if !ok {
			return TargetIdent{}, false
		}
	}
	return TargetIdent{s: name}, true
}

// String returns the validated identifier segment.
func (t TargetIdent) String() string { return t.s }

// IdentName returns the validated identifier segment for errors and logs.
func (t TargetIdent) IdentName() string { return t.s }

// marshalDeterministic encodes msg with the deterministic encoding.
func marshalDeterministic(msg proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

// unmarshalValue decodes value into msg. It skips the fields that msg does
// not know, at the top and in the messages inside it, so that a build reads
// the values that a later build writes with more fields.
func unmarshalValue(value []byte, msg proto.Message, what string) error {
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, msg); err != nil {
		return fmt.Errorf("decode %s of %d bytes: %w", what, len(value), err)
	}
	return nil
}

// EncodeOutboxGroupMeta returns the value of the key of a group. It fails
// when the group has no event, or the kind of the target is not known.
func EncodeOutboxGroupMeta(m OutboxGroupMeta) ([]byte, error) {
	kind, err := targetKindProto(m.TargetKind)
	if err != nil {
		return nil, err
	}
	if m.PendingCount == 0 {
		return nil, fmt.Errorf("encode a group of EMIT ASYNC INTO: the group has no event")
	}
	return marshalDeterministic(&internalv1.OutboxGroupMeta{
		PendingCount:          m.PendingCount,
		PendingBytes:          m.PendingBytes,
		OldestEmittedAtMicros: int64(m.OldestEmittedAtMicros),
		TargetKind:            kind,
		TargetSchema:          m.TargetSchema,
		TargetName:            m.TargetName,
	})
}

// MaxOutboxGroupMetaSize returns the size of the largest value that
// EncodeOutboxGroupMeta makes of a group whose target has the kind kind, a
// namespace of schemaBytes bytes, and a name of nameBytes bytes: the value
// with the largest counts and a time that is not 0. It fails when the kind
// of the target is not known.
func MaxOutboxGroupMetaSize(kind OutboxTargetKind, schemaBytes, nameBytes int) (int, error) {
	k, err := targetKindProto(kind)
	if err != nil {
		return 0, err
	}
	str := func(num protowire.Number, n int) int {
		if n == 0 {
			return 0
		}
		return protowire.SizeTag(num) + protowire.SizeBytes(n)
	}
	return protowire.SizeTag(1) + protowire.SizeVarint(math.MaxUint64) +
		protowire.SizeTag(2) + protowire.SizeVarint(math.MaxUint64) +
		protowire.SizeTag(3) + protowire.SizeFixed64() +
		protowire.SizeTag(4) + protowire.SizeVarint(uint64(k)) +
		str(5, schemaBytes) + str(6, nameBytes), nil
}

// targetKindProto returns the kind k as the message has it.
func targetKindProto(k OutboxTargetKind) (internalv1.OutboxTargetKind, error) {
	switch k {
	case OutboxTargetStream:
		return internalv1.OutboxTargetKind_OUTBOX_TARGET_KIND_STREAM, nil
	case OutboxTargetQueue:
		return internalv1.OutboxTargetKind_OUTBOX_TARGET_KIND_QUEUE, nil
	}
	return 0, fmt.Errorf("encode a group of EMIT ASYNC INTO: %d is no kind of target", k)
}

// DecodeOutboxGroupMeta reads a value that EncodeOutboxGroupMeta made.
func DecodeOutboxGroupMeta(value []byte) (OutboxGroupMeta, error) {
	var msg internalv1.OutboxGroupMeta
	if err := unmarshalValue(value, &msg, "a group of EMIT ASYNC INTO"); err != nil {
		return OutboxGroupMeta{}, err
	}
	m := OutboxGroupMeta{
		PendingCount:          msg.GetPendingCount(),
		PendingBytes:          msg.GetPendingBytes(),
		OldestEmittedAtMicros: ids.Stamp(msg.GetOldestEmittedAtMicros()),
		TargetSchema:          msg.GetTargetSchema(),
		TargetName:            msg.GetTargetName(),
	}
	switch msg.GetTargetKind() {
	case internalv1.OutboxTargetKind_OUTBOX_TARGET_KIND_STREAM:
		m.TargetKind = OutboxTargetStream
	case internalv1.OutboxTargetKind_OUTBOX_TARGET_KIND_QUEUE:
		m.TargetKind = OutboxTargetQueue
	case internalv1.OutboxTargetKind_OUTBOX_TARGET_KIND_UNSPECIFIED:
	}
	if m.TargetKind == 0 {
		return OutboxGroupMeta{}, fmt.Errorf("decode a group of EMIT ASYNC INTO: %d is no kind of target", msg.GetTargetKind())
	}
	if m.PendingCount == 0 {
		return OutboxGroupMeta{}, fmt.Errorf("decode a group of EMIT ASYNC INTO: the group has no event")
	}
	return m, nil
}

// OutboxHeader is one header of an event of EMIT ASYNC INTO.
type OutboxHeader struct {
	Name, Value string
}

// OutboxPayload is the value of an outbox_payload key: one event that a
// sender holds for delivery. EmittedAtMicros is the stamp of its emit in
// microseconds since the Unix epoch, EmittedDate is the wall-clock date for
// _emitted_at when it differs from EmittedAtMicros, and CatalogVersion is the
// catalog version with which its transaction encoded Columns, the typed
// columns in the encoding of the value of a row of a table. OriginShardID
// is the ID of the shard that committed it. Headers are in increasing order
// of their names, and CausedBy are the event IDs of the deliveries that its
// transaction settled, each once.
type OutboxPayload struct {
	EventID         [16]byte
	EmittedAtMicros ids.Stamp
	EmittedDate     opt.Val[ids.EpochMicros]
	CatalogVersion  ids.CatalogVersion
	OriginShardID   ids.ShardID
	OrderingKey     opt.Val[string]
	Headers         []OutboxHeader
	Columns         []byte
	CausedBy        [][16]byte
}

// Date returns the wall-clock date of p for _emitted_at: EmittedDate when set,
// and otherwise EmittedAtMicros.EpochMicros().
func (p OutboxPayload) Date() ids.EpochMicros {
	if d, ok := p.EmittedDate.Get(); ok {
		return d
	}
	return p.EmittedAtMicros.EpochMicros()
}

// EncodeOutboxPayload returns the value of an outbox_payload key. It fails
// when the event has no shard ID, when two of its headers are not in
// increasing order of their names, or when a causing event is there twice.
func EncodeOutboxPayload(p OutboxPayload) ([]byte, error) {
	if p.OriginShardID == "" {
		return nil, fmt.Errorf("encode an event of EMIT ASYNC INTO: the event has no shard ID")
	}
	msg := &internalv1.OutboxPayload{
		EventId:         p.EventID[:],
		EmittedAtMicros: int64(p.EmittedAtMicros),
		CatalogVersion:  uint64(p.CatalogVersion),
		OriginShardId:   string(p.OriginShardID),
		Payload:         p.Columns,
	}
	if key, ok := p.OrderingKey.Get(); ok {
		msg.OrderingKey = &key
	}
	if date, ok := p.EmittedDate.Get(); ok && date != p.EmittedAtMicros.EpochMicros() {
		msg.EmittedDateMicros = new(int64(date))
	}
	for i, h := range p.Headers {
		if i > 0 && p.Headers[i-1].Name >= h.Name {
			return nil, fmt.Errorf("encode an event of EMIT ASYNC INTO: its header %d is not after the header before it in the order of their names", i)
		}
		msg.Headers = append(msg.Headers, &internalv1.StreamEventHeader{Name: h.Name, Value: h.Value})
	}
	seen := make(map[[16]byte]bool, len(p.CausedBy))
	for i, id := range p.CausedBy {
		if seen[id] {
			return nil, fmt.Errorf("encode an event of EMIT ASYNC INTO: its causing event %d is there twice", i)
		}
		seen[id] = true
		msg.CausedBy = append(msg.CausedBy, id[:])
	}
	return marshalDeterministic(msg)
}

// DecodeOutboxPayload reads a value that EncodeOutboxPayload made.
func DecodeOutboxPayload(value []byte) (OutboxPayload, error) {
	var msg internalv1.OutboxPayload
	if err := unmarshalValue(value, &msg, "an event of EMIT ASYNC INTO"); err != nil {
		return OutboxPayload{}, err
	}
	if len(msg.GetEventId()) != 16 {
		return OutboxPayload{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: its event ID has %d bytes, want 16", len(msg.GetEventId()))
	}
	if msg.GetOriginShardId() == "" {
		return OutboxPayload{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: the event has no shard ID")
	}
	p := OutboxPayload{
		EventID:         [16]byte(msg.GetEventId()),
		EmittedAtMicros: ids.Stamp(msg.GetEmittedAtMicros()),
		CatalogVersion:  ids.CatalogVersion(msg.GetCatalogVersion()),
		OriginShardID:   ids.ShardID(msg.GetOriginShardId()),
	}
	if msg.OrderingKey != nil {
		p.OrderingKey = opt.Some(msg.GetOrderingKey())
	}
	if msg.EmittedDateMicros != nil {
		if date := ids.EpochMicros(*msg.EmittedDateMicros); date != p.EmittedAtMicros.EpochMicros() {
			p.EmittedDate = opt.Some(date)
		}
	}
	if cols := msg.GetPayload(); len(cols) > 0 {
		p.Columns = cols
	}
	// The checks that need no memory run first, so a refused value costs
	// little more than its message.
	hs, ids := msg.GetHeaders(), msg.GetCausedBy()
	for i := 1; i < len(hs); i++ {
		if hs[i-1].GetName() >= hs[i].GetName() {
			return OutboxPayload{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: its header %d is not after the header before it in the order of their names", i)
		}
	}
	for i, id := range ids {
		if len(id) != 16 {
			return OutboxPayload{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: its causing event %d has an ID of %d bytes, want 16", i, len(id))
		}
	}
	if len(hs) > 0 {
		p.Headers = make([]OutboxHeader, len(hs))
		for i, h := range hs {
			p.Headers[i] = OutboxHeader{Name: h.GetName(), Value: h.GetValue()}
		}
	}
	if len(ids) > 0 {
		seen := make(map[[16]byte]bool, len(ids))
		p.CausedBy = make([][16]byte, len(ids))
		for i, id := range ids {
			p.CausedBy[i] = [16]byte(id)
			if seen[p.CausedBy[i]] {
				return OutboxPayload{}, fmt.Errorf("decode an event of EMIT ASYNC INTO: its causing event %d is there twice", i)
			}
			seen[p.CausedBy[i]] = true
		}
	}
	return p, nil
}
