package checkcore

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// IsStreamKey reports whether key is a key of the state of the Streams: of
// the kinds stream_event, stream_meta, and stream_end.
func IsStreamKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.StreamEvent || k == keys.StreamMeta || k == keys.StreamEnd)
}

// IsStreamRange reports whether the range r deletes keys of the state of the
// Streams.
func IsStreamRange(r logentry.TableDeleteRange) bool {
	for _, k := range []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd} {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// IsDescriptorKey reports whether key is the key of a definition of an
// object of the catalog.
func IsDescriptorKey(key []byte) bool { return bytes.HasPrefix(key, keys.Descriptor.Tag()) }

// DroppedObject returns the object whose definition the delete of key
// deletes. ok is false for another key.
func DroppedObject(key []byte) (catalog.ObjectID, bool) {
	if !IsDescriptorKey(key) {
		return 0, false
	}
	id, err := catalog.DecodeDescriptorKey(key)
	return id, err == nil
}

// IsConsumerKey reports whether key is a key of the state of the Consumers.
func IsConsumerKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.ConsumerState
}

// IsConsumerRange reports whether the range r deletes keys of the state of
// the Consumers.
func IsConsumerRange(r logentry.TableDeleteRange) bool {
	k := keys.ConsumerState
	return bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0
}

var outboxKinds = []keys.Kind{keys.OutboxMeta, keys.OutboxPayload, keys.InboxDedup, keys.RetiredDedup}

// IsOutboxKey reports whether key is an outbox event key or operational control
// state key.
func IsOutboxKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (slices.Contains(outboxKinds, k) || k == keys.ControlState)
}

// IsOutboxRange reports whether r deletes any outbox key range.
func IsOutboxRange(r logentry.TableDeleteRange) bool {
	for _, k := range outboxKinds {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// IsAuthKey reports whether key is an auth catalog key (0x0d..0x11).
func IsAuthKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.Role || k == keys.Grant || k == keys.Token || k == keys.Issuer || k == keys.TokenHash)
}

func rangeOverlaps(r logentry.TableDeleteRange, k keys.Kind) bool {
	return bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0
}

func rangeWithin(r logentry.TableDeleteRange, k keys.Kind) bool {
	return bytes.Compare(k.Tag(), r.Lower) <= 0 && bytes.Compare(r.Upper, k.End()) <= 0
}

// IsStatsKind reports whether k is statement_stats (0x07) or tenant_stats
// (0x25).
func IsStatsKind(k keys.Kind) bool {
	return k == keys.StatementStats || k == keys.TenantStats
}

// IsStatsKey reports whether key is a statement_stats (0x07) or tenant_stats
// (0x25) key.
func IsStatsKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && IsStatsKind(k)
}

// IsStatsRange reports whether r overlaps statement_stats (0x07) or
// tenant_stats (0x25).
func IsStatsRange(r logentry.TableDeleteRange) bool {
	for _, k := range keys.Kinds() {
		if IsStatsKind(k) && rangeOverlaps(r, k) {
			return true
		}
	}
	return false
}

// IsStatsRangeOnly reports whether r lies entirely inside a single stats key
// kind (statement_stats or tenant_stats).
func IsStatsRangeOnly(r logentry.TableDeleteRange) bool {
	for _, k := range keys.Kinds() {
		if IsStatsKind(k) && rangeWithin(r, k) {
			return true
		}
	}
	return false
}

// IsCompletedKey reports whether key is a completed_event (0x26) key.
func IsCompletedKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.CompletedEvent
}

// IsCompletedRange reports whether r overlaps completed_event (0x26).
func IsCompletedRange(r logentry.TableDeleteRange) bool {
	return rangeOverlaps(r, keys.CompletedEvent)
}

// IsCompletedRangeOnly reports whether r lies entirely inside completed_event
// (0x26).
func IsCompletedRangeOnly(r logentry.TableDeleteRange) bool {
	return rangeWithin(r, keys.CompletedEvent)
}

// IsJobKey reports whether key is a job (0x06) key.
func IsJobKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.Job
}

// IsJobProgressKey reports whether key is a job_progress (0x27) key.
func IsJobProgressKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.JobProgress
}

// IsJobProgressRange reports whether r overlaps job_progress (0x27).
func IsJobProgressRange(r logentry.TableDeleteRange) bool {
	return rangeOverlaps(r, keys.JobProgress)
}

// IsJobProgressRangeOnly reports whether r lies entirely inside job_progress
// (0x27).
func IsJobProgressRangeOnly(r logentry.TableDeleteRange) bool {
	return rangeWithin(r, keys.JobProgress)
}

// CompletedKeyKind identifies the role of a valid completed_event (0x26) key.
type CompletedKeyKind uint8

const (
	// CompletedKeyShardCounts is the shard-local 0x00 counts key under NoTenant.
	CompletedKeyShardCounts CompletedKeyKind = iota + 1
	// CompletedKeyBucketAge is the shard-local 0x10 bucket age index key under NoTenant.
	CompletedKeyBucketAge
	// CompletedKeyBucketByID is the shard-local 0x11 bucket lookup key under NoTenant.
	CompletedKeyBucketByID
	// CompletedKeyCounts is the 0x01 per-tenant or global counts key.
	CompletedKeyCounts
	// CompletedKeyRecord is the 0x02 terminal event record key.
	CompletedKeyRecord
	// CompletedKeyByTime is the 0x03 completion-time index key.
	CompletedKeyByTime
)

// CompletedKeyInfo holds the decoded owner, role, and scope metadata of a
// valid completed_event (0x26) key.
//
//exhaustruct:enforce
type CompletedKeyInfo struct {
	ObjectID ids.ObjectID
	Kind     CompletedKeyKind
	Bucket   uint16
	Tenant   keyspace.Tenant
}

// DecodeCompletedKey validates key against the six completed_event (0x26) key
// shapes and returns its decoded owner and role metadata.
func DecodeCompletedKey(key []byte) (CompletedKeyInfo, bool) {
	if objID, err := consumerkey.DecodeCompletedShardCountsKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyShardCounts, Bucket: 0, Tenant: keyspace.NoTenant()}, true
	}
	if objID, _, bucket, err := consumerkey.DecodeCompletedBucketAgeKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyBucketAge, Bucket: bucket, Tenant: keyspace.NoTenant()}, true
	}
	if objID, bucket, err := consumerkey.DecodeCompletedBucketByIDKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyBucketByID, Bucket: bucket, Tenant: keyspace.NoTenant()}, true
	}
	if objID, tn, err := consumerkey.DecodeCompletedCountsKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyCounts, Bucket: tn.Bucket(), Tenant: tn}, true
	}
	if objID, tn, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyRecord, Bucket: tn.Bucket(), Tenant: tn}, true
	}
	if objID, tn, _, _, err := consumerkey.DecodeCompletedByTimeKey(key); err == nil {
		return CompletedKeyInfo{ObjectID: objID, Kind: CompletedKeyByTime, Bucket: tn.Bucket(), Tenant: tn}, true
	}
	return CompletedKeyInfo{ObjectID: 0, Kind: 0, Bucket: 0, Tenant: keyspace.Tenant{}}, false
}

// CommitRef uniquely identifies one committed WAL entry across shards because
// LSNs start at 1 independently on each shard.
type CommitRef struct {
	Shard ids.ShardID
	LSN   logentry.LSN
}

// EncodedTenantKeyPart returns the canonical encoded tenant component
// [8B tenant_type_id][2B bucket_id][tenant_id][0x00] produced by
// keyenc.AppendTenant, or nil when tn is NoTenant.
func EncodedTenantKeyPart(tn keyspace.Tenant) ([]byte, error) {
	if !tn.HasTenant() {
		return nil, nil
	}
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		return nil, err
	}
	return sp.Start[len(keys.TenantStats.Tag()):], nil
}
