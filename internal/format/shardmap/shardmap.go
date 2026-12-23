// Package shardmap defines canonical shard identifiers, the ShardMap placement
// table, SH-1 validation, and deterministic Protobuf encoding for the shard_map
// key.
//
// A valid ShardMap at any epoch >= 1 assigns every virtual bucket in [0, 1024)
// to a single Data Shard through sorted, contiguous, non-overlapping half-open
// ranges [Start, End). Optional per-tenant pins override bucket routing in O(1)
// time; unpinned tenants route by binary-searching the sorted bucket ranges in
// O(log R) time.
//
// # Names for errors and logs
//
// ShardName implements dberr.Named. ShardNameOf accepts only canonical shard
// IDs ("meta", "global", or "shard_<n>" with a canonical positive integer n),
// and the underlying string field is unexported, so no other package can build
// a ShardName holding arbitrary text.
package shardmap

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// Canonical shard IDs and default layout parameters.
const (
	// MetaID is the canonical ID of the Meta shard (catalog, auth, ShardMap).
	MetaID ids.ShardID = "meta"
	// GlobalID is the canonical ID of the Global Shard (shared untenantable
	// tables and tenantless events).
	GlobalID ids.ShardID = "global"
	// DefaultDataShards is the default number of tenant Data Shards (shard_1..shard_8).
	DefaultDataShards = 8

	shardPrefix = "shard_"
)

// DataShardID returns the canonical shard ID for a 1-based tenant Data Shard
// number (for example, 1 -> "shard_1").
func DataShardID(n int) ids.ShardID {
	return ids.ShardID(shardPrefix + strconv.Itoa(n))
}

// DefaultDataShardIDs returns the default tenant Data Shard IDs in canonical
// order ("shard_1".."shard_8").
func DefaultDataShardIDs() []ids.ShardID {
	shards := make([]ids.ShardID, DefaultDataShards)
	for i := range DefaultDataShards {
		shards[i] = DataShardID(i + 1)
	}
	return shards
}

// IsValidShardID reports whether id is a canonical shard ID: "meta",
// "global", or a valid tenant Data Shard ID ("shard_1", "shard_2", ...).
func IsValidShardID(id ids.ShardID) bool {
	return id == MetaID || id == GlobalID || IsValidDataShardID(id)
}

// IsValidDataShardID reports whether id is a canonical tenant Data Shard ID:
// "shard_<n>" where <n> is a canonical base-10 positive integer (>= 1).
func IsValidDataShardID(id ids.ShardID) bool {
	_, ok := ParseDataShardNum(id)
	return ok
}

// ParseDataShardNum parses a canonical tenant Data Shard ID ("shard_<n>" with
// canonical base-10 n >= 1) and returns n.
func ParseDataShardNum(id ids.ShardID) (uint64, bool) {
	suffix, ok := strings.CutPrefix(string(id), shardPrefix)
	if !ok || suffix == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(suffix, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	if strconv.FormatUint(n, 10) != suffix {
		return 0, false
	}
	return n, true
}

// CompareDataShardIDs orders canonical tenant Data Shard IDs numerically
// ("shard_9" before "shard_10"). Non-canonical values fall back to lexical
// order after canonical ones.
func CompareDataShardIDs(a, b ids.ShardID) int {
	an, aok := ParseDataShardNum(a)
	bn, bok := ParseDataShardNum(b)
	switch {
	case aok && bok:
		return cmp.Compare(an, bn)
	case aok:
		return -1
	case bok:
		return 1
	default:
		return strings.Compare(string(a), string(b))
	}
}

// ShardName is a validated canonical shard ID that an error or a log line may
// hold. The zero value is the empty name.
type ShardName struct {
	s string
}

// ShardNameOf returns id as a ShardName when id is a canonical shard ID.
func ShardNameOf(id ids.ShardID) (ShardName, bool) {
	if !IsValidShardID(id) {
		return ShardName{}, false
	}
	return ShardName{s: string(id)}, true
}

// String returns the canonical shard ID.
func (n ShardName) String() string { return n.s }

// IdentName returns the canonical shard ID for errors and logs.
func (n ShardName) IdentName() string { return n.s }

// BucketRange assigns the half-open virtual bucket range [Start, End) to one
// tenant Data Shard.
type BucketRange struct {
	Start   uint16
	End     uint16
	ShardID ids.ShardID
}

// Map is the shard placement map at a single epoch.
type Map struct {
	// Epoch is the monotonically increasing placement version, starting at 1.
	Epoch ids.ShardMapEpoch
	// Ranges are sorted, contiguous, non-overlapping half-open bucket ranges
	// covering [0, keyspace.BucketCount).
	Ranges []BucketRange
	// Pins maps explicitly pinned tenants to their dedicated Data Shard IDs.
	Pins map[Tenant]ids.ShardID
}

// Tenant names one tenant of a pin: its tenant type ID and its tenant ID.
type Tenant struct {
	TypeID ids.TenantTypeID
	ID     string
}

// compareTenants orders the pins: by tenant type ID, then by tenant ID.
func compareTenants(a, b Tenant) int {
	if c := cmp.Compare(a.TypeID, b.TypeID); c != 0 {
		return c
	}
	return strings.Compare(a.ID, b.ID)
}

// Default returns the initial ShardMap: epoch 1 with 8 contiguous ranges of
// 128 virtual buckets assigned to "shard_1".."shard_8" and no tenant pins.
func Default() Map {
	const width = keyspace.BucketCount / DefaultDataShards
	ranges := make([]BucketRange, DefaultDataShards)
	for i := range DefaultDataShards {
		start := uint16(i * width)
		ranges[i] = BucketRange{
			Start:   start,
			End:     start + width,
			ShardID: DataShardID(i + 1),
		}
	}
	return Map{
		Epoch:  1,
		Ranges: ranges,
	}
}

// Validate checks that m satisfies SH-1: Epoch >= 1, Ranges are sorted,
// non-empty, contiguous, non-overlapping, cover exactly [0, 1024), and every
// range and pin targets a valid Data Shard ID. It runs in O(R + P) time.
func (m Map) Validate() error {
	if m.Epoch == 0 {
		return fmt.Errorf("validate shard map: epoch must be at least 1")
	}
	if len(m.Ranges) == 0 {
		return fmt.Errorf("validate shard map: no bucket ranges")
	}
	var next uint16
	for i, r := range m.Ranges {
		if !IsValidDataShardID(r.ShardID) {
			return fmt.Errorf("validate shard map: range %d has invalid data shard ID %q", i, r.ShardID)
		}
		if r.Start >= r.End {
			return fmt.Errorf("validate shard map: range %d [%d, %d) is empty or reversed", i, r.Start, r.End)
		}
		if r.End > keyspace.BucketCount {
			return fmt.Errorf("validate shard map: range %d [%d, %d) exceeds bucket count %d", i, r.Start, r.End, keyspace.BucketCount)
		}
		if r.Start < next {
			return fmt.Errorf("validate shard map: range %d [%d, %d) overlaps or is out of order after bucket %d", i, r.Start, r.End, next)
		}
		if r.Start > next {
			return fmt.Errorf("validate shard map: gap covering buckets [%d, %d) before range %d", next, r.Start, i)
		}
		next = r.End
	}
	if next != keyspace.BucketCount {
		return fmt.Errorf("validate shard map: gap covering buckets [%d, %d) after last range", next, keyspace.BucketCount)
	}
	for _, tn := range slices.SortedFunc(maps.Keys(m.Pins), compareTenants) {
		shardID := m.Pins[tn]
		if tn.TypeID == ids.NoTenantType || tn.TypeID >= keyspace.MaxTenantTypeID {
			return fmt.Errorf("validate shard map: pin has the tenant type ID %d outside 1..%d", tn.TypeID, keyspace.MaxTenantTypeID-1)
		}
		if tn.ID == "" {
			return fmt.Errorf("validate shard map: pin has an empty tenant ID")
		}
		if strings.IndexByte(tn.ID, 0) >= 0 {
			return fmt.Errorf("validate shard map: pin tenant ID contains the byte 00")
		}
		if !IsValidDataShardID(shardID) {
			return fmt.Errorf("validate shard map: pin has invalid data shard ID %q", shardID)
		}
	}
	return nil
}

// ActiveTenantShards returns the deduplicated tenant Data Shard IDs
// referenced by m.Ranges or m.Pins, sorted numerically.
func (m Map) ActiveTenantShards() []ids.ShardID {
	seen := make(map[ids.ShardID]struct{}, len(m.Ranges)+len(m.Pins))
	for _, r := range m.Ranges {
		seen[r.ShardID] = struct{}{}
	}
	for _, tn := range slices.SortedFunc(maps.Keys(m.Pins), compareTenants) {
		seen[m.Pins[tn]] = struct{}{}
	}
	return slices.SortedFunc(maps.Keys(seen), CompareDataShardIDs)
}

// ShardForBucket returns the Data Shard ID owning virtual bucket b by
// binary-searching m.Ranges in O(log R) time, or "" if no range contains b.
func (m Map) ShardForBucket(b uint16) ids.ShardID {
	i, found := slices.BinarySearchFunc(m.Ranges, b, func(r BucketRange, target uint16) int {
		switch {
		case target < r.Start:
			return 1
		case target >= r.End:
			return -1
		default:
			return 0
		}
	})
	if !found {
		return ""
	}
	return m.Ranges[i].ShardID
}

// ShardForTenant returns the Data Shard ID owning the tenant ID tenantID of
// the tenant type typeID. Explicit pins take precedence in O(1) time;
// unpinned tenants route through BucketOf(typeID, tenantID) and binary
// search over m.Ranges in O(log R) time.
func (m Map) ShardForTenant(typeID ids.TenantTypeID, tenantID string) ids.ShardID {
	if shardID, ok := m.Pins[Tenant{TypeID: typeID, ID: tenantID}]; ok {
		return shardID
	}
	return m.ShardForBucket(keyspace.BucketOf(typeID, tenantID))
}

// Marshal validates m and encodes it into deterministic Protobuf bytes.
func Marshal(m Map) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("marshal shard map: %w", err)
	}
	msg := &internalv1.ShardMap{
		Epoch:  uint64(m.Epoch),
		Ranges: make([]*internalv1.BucketRange, len(m.Ranges)),
	}
	for i, r := range m.Ranges {
		msg.Ranges[i] = &internalv1.BucketRange{
			Start:   uint32(r.Start),
			End:     uint32(r.End),
			ShardId: string(r.ShardID),
		}
	}
	if len(m.Pins) > 0 {
		msg.Pins = make([]*internalv1.TenantPin, 0, len(m.Pins))
		for _, tn := range slices.SortedFunc(maps.Keys(m.Pins), compareTenants) {
			msg.Pins = append(msg.Pins, &internalv1.TenantPin{
				TenantTypeId: uint64(tn.TypeID),
				TenantId:     tn.ID,
				ShardId:      string(m.Pins[tn]),
			})
		}
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshal shard map: %w", err)
	}
	return data, nil
}

// Unmarshal decodes Protobuf bytes produced by Marshal and validates the
// resulting Map against SH-1. Unknown fields are skipped for forward
// compatibility.
func Unmarshal(data []byte) (Map, error) {
	var msg internalv1.ShardMap
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return Map{}, fmt.Errorf("unmarshal shard map: %w", err)
	}
	m := Map{
		Epoch:  ids.ShardMapEpoch(msg.GetEpoch()),
		Ranges: make([]BucketRange, len(msg.GetRanges())),
	}
	for i, r := range msg.GetRanges() {
		start, end := r.GetStart(), r.GetEnd()
		if start > keyspace.BucketCount || end > keyspace.BucketCount {
			return Map{}, fmt.Errorf("unmarshal shard map: range %d [%d, %d) exceeds bucket count %d", i, start, end, keyspace.BucketCount)
		}
		m.Ranges[i] = BucketRange{
			Start:   uint16(start),
			End:     uint16(end),
			ShardID: ids.ShardID(r.GetShardId()),
		}
	}
	if pins := msg.GetPins(); len(pins) > 0 {
		m.Pins = make(map[Tenant]ids.ShardID, len(pins))
		for i, p := range pins {
			tn := Tenant{TypeID: ids.TenantTypeID(p.GetTenantTypeId()), ID: p.GetTenantId()}
			if _, dup := m.Pins[tn]; dup {
				return Map{}, fmt.Errorf("unmarshal shard map: duplicate tenant pin at index %d", i)
			}
			m.Pins[tn] = ids.ShardID(p.GetShardId())
		}
	}
	if err := m.Validate(); err != nil {
		return Map{}, fmt.Errorf("unmarshal shard map: %w", err)
	}
	return m, nil
}
