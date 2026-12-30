// Package ids holds a distinct type for each kind of ID, version, and unit
// that crosses packages.
//
// Each type has its own name, so the compiler rejects a value of one kind
// where another kind belongs: a column ID where an index ID belongs, a row ID
// where a chunk ID belongs, a catalog version where an epoch of the shard map
// belongs, or microseconds of a duration where microseconds since the epoch
// belong. A raw integer or string becomes one of these types in one place,
// where it is read from or written to a byte format.
//
// The kinds:
//
//   - ObjectID: a catalog object, of any kind. A table has an ObjectID, and
//     no ID of its own kind. 0 is no object.
//   - TenantTypeID: the tenant type that a table is keyed by. NoTenantType
//     is a table with no tenant type.
//   - ColumnID, IndexID, ConstraintID, LinkID: a column, an index, a
//     constraint, and a table-level LINK, each in its table.
//   - DeleteHookID: an ON DELETE EMIT INTO hook in its table.
//   - RowID: the internal ID of a row in its table. ChunkID: the bitmap
//     chunk that holds a row ID.
//   - StreamPos: the position of an event in a stream of the Stream layer.
//     StreamSeq: the sequence number of an event in its Stream on its shard.
//   - CatalogVersion: a version of the catalog. ShardMapEpoch: a version of
//     the shard map. LeaseEpoch: a generation of a table DML job lease.
//   - ShardID: a shard. TraceID: the trace of a request.
//   - JobID: a job (non-zero 16-byte UUID).
//   - DatabaseID: a database instance (non-zero 16-byte UUID).
//   - HistoryNumber, HistoryID, DatabaseHistory: a database history's 1-based
//     number, non-zero 16-byte ID, and their combination with DatabaseID.
//   - QueryID: a running query or transaction (non-zero 16-byte UUID).
//   - WatchID: a Watch stream (non-zero 16-byte UUID).
//   - Tag: a validated request tag for statistics and query inspection.
//   - StatementFingerprint: SHA-256 digest of a full normalized SQL shape.
//   - StatsPeriodStart: UTC Unix microseconds aligned to a 10-minute period.
//   - EpochMicros: a time, in microseconds since the Unix epoch.
//     Stamp: a logical timestamp (HLC) in whole microseconds since the Unix
//     epoch that orders entries and events across shards.
//     DurationMicros: a length of time, in microseconds.
//
// The types hold no state, and convert to and from their raw form with a
// Go conversion. The package imports only internal/opt.
package ids

import (
	"math"
	"math/bits"
	"time"
)

// ObjectID is the ID of a namespace, nominal type, table, Stream, Queue,
// Consumer, Schedule, or token. The instance gives the IDs from 1 up, and
// never gives an ID twice, also after the object is dropped. 0 is no object.
type ObjectID uint64

// TenantTypeID is the ID of the tenant type that a table is keyed by.
type TenantTypeID uint64

// NoTenantType is the TenantTypeID of a table that has no tenant type.
const NoTenantType TenantTypeID = 0

// ColumnID is the ID of a column in its table. The table gives the IDs from
// 1 up, and never gives an ID twice, also after the column is dropped. A row
// holds the value of a column under its ID.
type ColumnID uint32

// IndexID is the ID of an index in its table, given like a ColumnID.
type IndexID uint32

// ConstraintID is the ID of a constraint in its table, given like a
// ColumnID. The primary key is a constraint.
type ConstraintID uint32

// LinkID is the ID of a table-level LINK in its table, given like a
// ColumnID.
type LinkID uint32

// DeleteHookID is the ID of an ON DELETE EMIT INTO hook in its table, given
// like a ColumnID.
type DeleteHookID uint32

// RowID is the internal ID of a row in its table.
type RowID uint64

// ChunkID is the ID of the bitmap chunk that holds a range of row IDs.
type ChunkID uint64

// StreamPos is the position of an event in a stream of the Stream layer.
// Positions start at 0, and each event gets the position after the one
// before it.
type StreamPos uint64

// StreamSeq is the sequence number of an event in its Stream on its shard.
// Sequence numbers start at 1.
type StreamSeq uint64

// CatalogVersion is a version of the catalog.
type CatalogVersion uint64

// ShardMapEpoch is a version of the shard map. It increases with each
// change of the placement.
type ShardMapEpoch uint64

// LeaseEpoch is the monotonic generation of a shard-scoped table DML job
// lease. Valid lease epochs are non-zero.
type LeaseEpoch uint64

// ShardID is the ID of a shard.
type ShardID string

// TraceID is the ID of the trace of a request.
type TraceID string

// EpochMicros is a time, in microseconds since the Unix epoch, in UTC.
type EpochMicros int64

// EpochMicrosOf returns t in microseconds since the Unix epoch. It cuts the
// part of a microsecond of t toward the past.
func EpochMicrosOf(t time.Time) EpochMicros {
	return EpochMicros(t.UnixMicro())
}

// Time returns e as a time in UTC.
func (e EpochMicros) Time() time.Time {
	return time.UnixMicro(int64(e)).UTC()
}

// Add returns the time d after e. Like the sum of two int64, it wraps
// around past the range of an EpochMicros.
func (e EpochMicros) Add(d DurationMicros) EpochMicros { return e + EpochMicros(d) }

// StampAfter returns the stamp d microseconds after e. When d is negative or
// the sum exceeds math.MaxInt64, it returns math.MaxInt64 and false.
func (e EpochMicros) StampAfter(d DurationMicros) (Stamp, bool) {
	if d < 0 {
		return Stamp(math.MaxInt64), false
	}
	sum, carry := bits.Add64(uint64(e)^1<<63, uint64(d), 0)
	if carry != 0 {
		return Stamp(math.MaxInt64), false
	}
	return Stamp(sum ^ 1<<63), true
}

// Sub returns the time d before e. Like the difference of two int64, it
// wraps around past the range of an EpochMicros.
func (e EpochMicros) Sub(d DurationMicros) EpochMicros { return e - EpochMicros(d) }

// DelaySince returns the non-negative difference from at to e in
// microseconds, returning 0 when e is not after at and saturating at
// math.MaxInt64.
func (e EpochMicros) DelaySince(at EpochMicros) DurationMicros {
	if int64(e) <= int64(at) {
		return 0
	}
	diff := uint64(e) - uint64(at)
	if diff > math.MaxInt64 {
		return math.MaxInt64
	}
	return DurationMicros(diff)
}

// Stamp is a logical timestamp in whole microseconds since the Unix epoch, in
// UTC. It orders entries and events across shards and never goes back. It is
// a distinct type from EpochMicros so a stamp cannot be compared with a date.
type Stamp int64

// StampOf returns t in whole microseconds since the Unix epoch. It cuts the
// part of a microsecond of t toward the past.
func StampOf(t time.Time) Stamp {
	return Stamp(t.UnixMicro())
}

// Time returns s as a time in UTC.
func (s Stamp) Time() time.Time {
	return time.UnixMicro(int64(s)).UTC()
}

// EpochMicros converts s to the EpochMicros with the same microsecond count.
func (s Stamp) EpochMicros() EpochMicros {
	return EpochMicros(s)
}

// Next returns the stamp 1 microsecond after s. Like the sum of two int64, it
// wraps around past the range of a Stamp.
func (s Stamp) Next() Stamp { return s + 1 }

// Add returns the stamp d after s. Like the sum of two int64, it wraps around
// past the range of a Stamp.
func (s Stamp) Add(d DurationMicros) Stamp { return s + Stamp(d) }

// Sub returns the stamp d before s. Like the difference of two int64, it
// wraps around past the range of a Stamp.
func (s Stamp) Sub(d DurationMicros) Stamp { return s - Stamp(d) }

// DelaySince returns the non-negative difference from at to s in
// microseconds, returning 0 when s is not after at and saturating at
// math.MaxInt64.
func (s Stamp) DelaySince(at EpochMicros) DurationMicros {
	if int64(s) <= int64(at) {
		return 0
	}
	diff := uint64(s) - uint64(at)
	if diff > math.MaxInt64 {
		return math.MaxInt64
	}
	return DurationMicros(diff)
}

// DurationMicros is a length of time, in microseconds.
type DurationMicros int64

// DurationMicrosOf returns d in microseconds. It cuts the part of a
// microsecond of d toward 0.
func DurationMicrosOf(d time.Duration) DurationMicros {
	return DurationMicros(d.Microseconds())
}

// Duration returns m as a time.Duration. It returns false when m is outside
// the range of a time.Duration.
func (m DurationMicros) Duration() (time.Duration, bool) {
	const limit = int64(1<<63-1) / int64(time.Microsecond)
	if int64(m) > limit || int64(m) < -limit {
		return 0, false
	}
	return time.Duration(m) * time.Microsecond, true
}
