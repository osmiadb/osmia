package consumerkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// The keys of the kind completed_event (0x26) hold bounded terminal event
// records for one Consumer, Queue, or Schedule on one shard. After the
// generated prefix [0x26][object_id][tenant part], one mark byte selects the
// key shape:
//
// Under NoTenant only (shard-local metadata; 0x10 and 0x11 hold zero
// tenant_id bytes):
//   - 0x00: prefix || 0x00 -> CompletedCounts for the whole shard.
//   - 0x10: prefix || 0x10 || bucket_oldest_at (8B) || uint16(bucket_id) (2B)
//     -> empty value.
//   - 0x11: prefix || 0x11 || uint16(bucket_id) (2B) -> bucket_oldest_at (8B).
//
// Under a tenant (for TENANT KEY objects) or NoTenant (for global objects):
//   - 0x01: prefix || 0x01 -> CompletedCounts for the tenant or global object.
//   - 0x02: prefix || 0x02 || event_id (16B) -> CompletedRecord.
//   - 0x03: prefix || 0x03 || completed_at (8B) || event_id (16B) -> empty.
const (
	completedShardCountsMark byte = 0x00
	completedCountsMark      byte = 0x01
	completedRecordMark      byte = 0x02
	completedByTimeMark      byte = 0x03
	completedBucketAgeMark   byte = 0x10
	completedBucketByIDMark  byte = 0x11

	// CompletedCountsMinSize is the encoded size of a zero CompletedCounts value.
	CompletedCountsMinSize = 8 + 8 + 1
	// CompletedCountsMaxSize is the encoded size of a non-empty CompletedCounts
	// value including OldestCompletedAt.
	CompletedCountsMaxSize = CompletedCountsMinSize + 8
	// CompletedBucketTimeValueSize is the encoded size of a 0x11 value.
	CompletedBucketTimeValueSize = 8
	completedRecordFixedSize     = 8 + 8 + 1 + 3*8
)

// CompletedOutcome is the closed 4-value enum describing why an event reached
// a terminal completed_event record.
type CompletedOutcome uint8

// The terminal outcomes of a completed_event record.
const (
	CompletedOutcomeAck CompletedOutcome = iota + 1
	CompletedOutcomeTerm
	CompletedOutcomeMaxDeliver
	CompletedOutcomeMaxDefer
)

// Valid reports whether o is one of the four terminal outcomes.
func (o CompletedOutcome) Valid() bool {
	return o >= CompletedOutcomeAck && o <= CompletedOutcomeMaxDefer
}

// String returns the SQL string representation of o.
func (o CompletedOutcome) String() string {
	switch o {
	case CompletedOutcomeAck:
		return "ACK"
	case CompletedOutcomeTerm:
		return "TERM"
	case CompletedOutcomeMaxDeliver:
		return "MAX_DELIVER"
	case CompletedOutcomeMaxDefer:
		return "MAX_DEFER"
	}
	return ""
}

// CompletedCounts holds the count, byte total (0x02 key+value bytes only), and
// oldest completion time of completed_event records for a shard or tenant.
type CompletedCounts struct {
	Count             uint64
	SizeBytes         uint64
	OldestCompletedAt opt.Val[ids.EpochMicros]
}

// CompletedRecord holds the payload-free terminal metadata stored at mark 0x02.
type CompletedRecord struct {
	Seq          ids.StreamSeq
	CompletedAt  ids.EpochMicros
	Outcome      CompletedOutcome
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	LastError    opt.Val[string]
}

func completedShardKey(objectID ids.ObjectID, mark byte) []byte {
	key := keyenc.AppendID(keys.CompletedEvent.Tag(), objectID)
	return append(key, keyenc.NoTenantMarker[0], keyenc.NoTenantMarker[1], mark)
}

func completedKey(objectID ids.ObjectID, tenant keyspace.Tenant, mark byte) ([]byte, error) {
	prefix, err := CompletedEventPrefix(objectID, tenant)
	if err != nil {
		return nil, err
	}
	return append(prefix, mark), nil
}

func cutCompletedKey(key []byte, mark byte, size int, what string) (objectID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {
	objectID, tenant, rest, err = DecodeCompletedEventPrefix(key)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	if len(rest) == 0 || rest[0] != mark {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a completed_event key: key is not %s", what)
	}
	rest = rest[1:]
	if len(rest) != size {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a completed_event key %s: key has %d bytes after mark, want %d", what, len(rest), size)
	}
	return objectID, tenant, rest, nil
}

func cutCompletedShardKey(key []byte, mark byte, size int, what string) (objectID ids.ObjectID, rest []byte, err error) {
	var tenant keyspace.Tenant
	objectID, tenant, rest, err = cutCompletedKey(key, mark, size, what)
	if err != nil {
		return 0, nil, err
	}
	if tenant.HasTenant() {
		return 0, nil, fmt.Errorf("decode a completed_event key %s: key carries a tenant", what)
	}
	return objectID, rest, nil
}

// CompletedShardCountsKey returns the shard-level metadata key (0x00) holding
// the aggregate CompletedCounts for objectID on the shard.
func CompletedShardCountsKey(objectID ids.ObjectID) []byte {
	return completedShardKey(objectID, completedShardCountsMark)
}

// DecodeCompletedShardCountsKey decodes a 0x00 shard-level counts key.
func DecodeCompletedShardCountsKey(key []byte) (ids.ObjectID, error) {
	objectID, _, err := cutCompletedShardKey(key, completedShardCountsMark, 0, "shard counts")
	return objectID, err
}

// CompletedBucketAgeKey returns the shard-local bucket age index key (0x10)
// storing (oldestAt, bucketID) with zero tenant_id bytes.
func CompletedBucketAgeKey(objectID ids.ObjectID, oldestAt ids.EpochMicros, bucketID uint16) ([]byte, error) {
	if bucketID >= keyspace.BucketCount {
		return nil, fmt.Errorf("encode a completed_event bucket age key: bucket ID %d is outside 0..%d", bucketID, keyspace.BucketCount-1)
	}
	key := keyenc.AppendInt64Of(completedShardKey(objectID, completedBucketAgeMark), oldestAt)
	return binary.BigEndian.AppendUint16(key, bucketID), nil
}

// DecodeCompletedBucketAgeKey decodes a 0x10 bucket age index key.
func DecodeCompletedBucketAgeKey(key []byte) (objectID ids.ObjectID, oldestAt ids.EpochMicros, bucketID uint16, err error) {
	objectID, rest, err := cutCompletedShardKey(key, completedBucketAgeMark, 8+2, "bucket age index")
	if err != nil {
		return 0, 0, 0, err
	}
	oldestAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	bucketID = binary.BigEndian.Uint16(rest)
	if bucketID >= keyspace.BucketCount {
		return 0, 0, 0, fmt.Errorf("decode a completed_event bucket age key: bucket ID %d is outside 0..%d", bucketID, keyspace.BucketCount-1)
	}
	return objectID, oldestAt, bucketID, nil
}

// CompletedBucketByIDKey returns the shard-local bucket lookup key (0x11)
// storing only bucketID with zero tenant_id bytes.
func CompletedBucketByIDKey(objectID ids.ObjectID, bucketID uint16) ([]byte, error) {
	if bucketID >= keyspace.BucketCount {
		return nil, fmt.Errorf("encode a completed_event bucket lookup key: bucket ID %d is outside 0..%d", bucketID, keyspace.BucketCount-1)
	}
	return binary.BigEndian.AppendUint16(completedShardKey(objectID, completedBucketByIDMark), bucketID), nil
}

// DecodeCompletedBucketByIDKey decodes a 0x11 bucket lookup key.
func DecodeCompletedBucketByIDKey(key []byte) (objectID ids.ObjectID, bucketID uint16, err error) {
	objectID, rest, err := cutCompletedShardKey(key, completedBucketByIDMark, 2, "bucket lookup")
	if err != nil {
		return 0, 0, err
	}
	bucketID = binary.BigEndian.Uint16(rest)
	if bucketID >= keyspace.BucketCount {
		return 0, 0, fmt.Errorf("decode a completed_event bucket lookup key: bucket ID %d is outside 0..%d", bucketID, keyspace.BucketCount-1)
	}
	return objectID, bucketID, nil
}

// CompletedCountsKey returns the per-tenant (or global object) counts key
// (0x01).
func CompletedCountsKey(objectID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {
	return completedKey(objectID, tenant, completedCountsMark)
}

// DecodeCompletedCountsKey decodes a 0x01 counts key.
func DecodeCompletedCountsKey(key []byte) (objectID ids.ObjectID, tenant keyspace.Tenant, err error) {
	objectID, tenant, _, err = cutCompletedKey(key, completedCountsMark, 0, "tenant counts")
	return objectID, tenant, err
}

// CompletedRecordKey returns the primary completed-event record key (0x02).
func CompletedRecordKey(objectID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte) ([]byte, error) {
	key, err := completedKey(objectID, tenant, completedRecordMark)
	if err != nil {
		return nil, err
	}
	return append(key, eventID[:]...), nil
}

// DecodeCompletedRecordKey decodes a 0x02 primary record key.
func DecodeCompletedRecordKey(key []byte) (objectID ids.ObjectID, tenant keyspace.Tenant, eventID [16]byte, err error) {
	objectID, tenant, rest, err := cutCompletedKey(key, completedRecordMark, 16, "record")
	if err != nil {
		return 0, keyspace.Tenant{}, eventID, err
	}
	return objectID, tenant, [16]byte(rest), nil
}

// CompletedByTimeKey returns the secondary index key (0x03) ordered by
// (completedAt, eventID).
func CompletedByTimeKey(objectID ids.ObjectID, tenant keyspace.Tenant, completedAt ids.EpochMicros, eventID [16]byte) ([]byte, error) {
	key, err := completedKey(objectID, tenant, completedByTimeMark)
	if err != nil {
		return nil, err
	}
	return append(keyenc.AppendInt64Of(key, completedAt), eventID[:]...), nil
}

// DecodeCompletedByTimeKey decodes a 0x03 secondary time index key.
func DecodeCompletedByTimeKey(key []byte) (objectID ids.ObjectID, tenant keyspace.Tenant, completedAt ids.EpochMicros, eventID [16]byte, err error) {
	objectID, tenant, rest, err := cutCompletedKey(key, completedByTimeMark, 8+16, "time index")
	if err != nil {
		return 0, keyspace.Tenant{}, 0, eventID, err
	}
	completedAt, rest, _ = keyenc.DecodeEpochMicros(rest)
	return objectID, tenant, completedAt, [16]byte(rest), nil
}

// CompletedTenantStateSpan returns the span of marks 0x01..0x03 for objectID
// and tenant, excluding shard-local NoTenant metadata keys (0x00, 0x10, 0x11).
func CompletedTenantStateSpan(objectID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	prefix, err := CompletedEventPrefix(objectID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.MarkSpan(prefix, completedCountsMark, completedByTimeMark+1), nil
}

// CompletedRecordsSpan returns the span of primary record keys (0x02) for
// objectID and tenant.
func CompletedRecordsSpan(objectID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	key, err := completedKey(objectID, tenant, completedRecordMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// CompletedByTimeSpan returns the span of secondary time index keys (0x03) for
// objectID and tenant.
func CompletedByTimeSpan(objectID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	key, err := completedKey(objectID, tenant, completedByTimeMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// CompletedBucketAgeSpan returns the span of shard-local 0x10 bucket age keys
// for objectID.
func CompletedBucketAgeSpan(objectID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(completedShardKey(objectID, completedBucketAgeMark))
}

// CompletedBucketByIDSpan returns the span of shard-local 0x11 bucket lookup
// keys for objectID.
func CompletedBucketByIDSpan(objectID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(completedShardKey(objectID, completedBucketByIDMark))
}

// CompletedRecordBytes returns the byte size accounted by completed_max_bytes
// and pagination scan accounting for one primary record (mark 0x02): the
// encoded 0x02 key length plus value length only.
func CompletedRecordBytes(recordKey, recordValue []byte) (uint64, error) {
	if _, _, _, err := DecodeCompletedRecordKey(recordKey); err != nil {
		return 0, fmt.Errorf("count completed_event record bytes: %w", err)
	}
	return uint64(len(recordKey) + len(recordValue)), nil
}

// EncodeCompletedCounts encodes c into its canonical binary representation.
// Count == 0 requires SizeBytes == 0 and OldestCompletedAt absent; Count > 0
// requires OldestCompletedAt present.
func EncodeCompletedCounts(c CompletedCounts) ([]byte, error) {
	oldest, hasOldest := c.OldestCompletedAt.Get()
	if c.Count == 0 && (c.SizeBytes != 0 || hasOldest) {
		return nil, fmt.Errorf("encode completed_event counts: count is 0 with size %d and hasOldest %t", c.SizeBytes, hasOldest)
	}
	if c.Count > 0 && !hasOldest {
		return nil, fmt.Errorf("encode completed_event counts: count is %d without oldest completion time", c.Count)
	}
	size := CompletedCountsMinSize
	if hasOldest {
		size += 8
	}
	out := make([]byte, 0, size)
	out = binary.BigEndian.AppendUint64(out, c.Count)
	out = binary.BigEndian.AppendUint64(out, c.SizeBytes)
	if !hasOldest {
		return append(out, 0), nil
	}
	return keyenc.AppendTime(append(out, 1), oldest), nil
}

// DecodeCompletedCounts decodes a CompletedCounts value.
func DecodeCompletedCounts(value []byte) (CompletedCounts, error) {
	if len(value) != CompletedCountsMinSize && len(value) != CompletedCountsMinSize+8 {
		return CompletedCounts{}, fmt.Errorf("decode completed_event counts: value has %d bytes, want %d or %d", len(value), CompletedCountsMinSize, CompletedCountsMinSize+8)
	}
	c := CompletedCounts{
		Count:     binary.BigEndian.Uint64(value),
		SizeBytes: binary.BigEndian.Uint64(value[8:]),
	}
	switch value[16] {
	case 0:
		if len(value) != CompletedCountsMinSize {
			return CompletedCounts{}, fmt.Errorf("decode completed_event counts: absent oldest time has %d trailing bytes", len(value)-CompletedCountsMinSize)
		}
		if c.Count != 0 || c.SizeBytes != 0 {
			return CompletedCounts{}, fmt.Errorf("decode completed_event counts: count %d and size %d have no oldest completion time", c.Count, c.SizeBytes)
		}
	case 1:
		if len(value) != CompletedCountsMinSize+8 {
			return CompletedCounts{}, fmt.Errorf("decode completed_event counts: present oldest time ends early")
		}
		if c.Count == 0 {
			return CompletedCounts{}, fmt.Errorf("decode completed_event counts: count is 0 with oldest completion time set")
		}
		c.OldestCompletedAt = opt.Some(keyenc.DecodeTime(value[17:]))
	default:
		return CompletedCounts{}, fmt.Errorf("decode completed_event counts: invalid oldest time flag %#02x", value[16])
	}
	return c, nil
}

// EncodeCompletedBucketOldestAt encodes the 8-byte value stored at mark 0x11.
func EncodeCompletedBucketOldestAt(at ids.EpochMicros) []byte {
	return keyenc.AppendTime(make([]byte, 0, CompletedBucketTimeValueSize), at)
}

// DecodeCompletedBucketOldestAt decodes the 8-byte value stored at mark 0x11.
func DecodeCompletedBucketOldestAt(value []byte) (ids.EpochMicros, error) {
	if len(value) != CompletedBucketTimeValueSize {
		return 0, fmt.Errorf("decode completed_event bucket oldest time: value has %d bytes, want %d", len(value), CompletedBucketTimeValueSize)
	}
	return keyenc.DecodeTime(value), nil
}

// CompletedRecordSize returns the encoded value size of a 0x02
// completed_event record whose LastError has byte length lastErrorLen.
func CompletedRecordSize(lastErrorLen opt.Val[int]) int {
	return completedRecordFixedSize + keyenc.OptionalSize(lastErrorLen)
}

// EncodeCompletedRecord encodes r as the value of a 0x02 primary record key.
func EncodeCompletedRecord(r CompletedRecord) ([]byte, error) {
	if !r.Outcome.Valid() {
		return nil, fmt.Errorf("encode completed_event record: invalid outcome %d", r.Outcome)
	}
	var errLen opt.Val[int]
	if s, ok := r.LastError.Get(); ok {
		errLen = opt.Some(len(s))
	}
	out := make([]byte, 0, completedRecordFixedSize+keyenc.OptionalSize(errLen))
	out = binary.BigEndian.AppendUint64(out, uint64(r.Seq))
	out = keyenc.AppendTime(out, r.CompletedAt)
	out = append(out, byte(r.Outcome))
	for _, n := range []uint64{r.DeliverCount, r.DeferCount, r.RedriveCount} {
		out = binary.BigEndian.AppendUint64(out, n)
	}
	return keyenc.AppendOptional(out, r.LastError), nil
}

// DecodeCompletedRecord decodes a 0x02 primary record value.
func DecodeCompletedRecord(value []byte) (CompletedRecord, error) {
	r := keyenc.NewFieldReader(value, "a completed_event record")
	fixed := r.Fixed(completedRecordFixedSize)
	if r.Err() != nil {
		return CompletedRecord{}, r.Err()
	}
	outcome := CompletedOutcome(fixed[16])
	if !outcome.Valid() {
		return CompletedRecord{}, fmt.Errorf("decode the value of a completed_event record: invalid outcome %d", outcome)
	}
	rec := CompletedRecord{
		Seq:          ids.StreamSeq(binary.BigEndian.Uint64(fixed)),
		CompletedAt:  keyenc.DecodeTime(fixed[8:]),
		Outcome:      outcome,
		DeliverCount: binary.BigEndian.Uint64(fixed[17:]),
		DeferCount:   binary.BigEndian.Uint64(fixed[25:]),
		RedriveCount: binary.BigEndian.Uint64(fixed[33:]),
		LastError:    r.Optional(),
	}
	if err := r.End(); err != nil {
		return CompletedRecord{}, err
	}
	return rec, nil
}
