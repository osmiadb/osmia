package adjudicator

import (
	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// Config is what an Adjudicator runs on.
type Config struct {
	// Journal is the Journal to which the Adjudicator appends the entries.
	Journal Journal
	// Closed is the error in the chain of an error of Journal after it
	// closed.
	Closed error
	// NotLeader is the error in the chain of an error of Append when the
	// node is not the leader, or when the leader dropped the entry. The
	// Journal then never commits the entry.
	NotLeader error
	// EntryLost is the error in the chain of an error of WaitCommitted when
	// the entry never commits.
	EntryLost error
	// Clock is the clock under the leader time.
	Clock clock.Clock
	// LeaderClock, when non-nil, is shared across Adjudicators on the node so
	// LeaderTime and uuidv7() remain monotonic across shards.
	LeaderClock *LeaderClock
	// LeaderTime is the stamp of the last entry before the term, or None
	// before the first entry, when LeaderClock is nil.
	LeaderTime opt.Val[ids.Stamp]
	// Floor is the LSN of the last entry before the term. Every snapshot of
	// a request of the term is at Floor or after it.
	Floor logentry.LSN
	// Term is the leadership term of this Adjudicator, used to drop only this
	// term's unapplied pending writes from History when the term ends.
	Term logentry.Term
	// History, when non-nil, is the shard-lifetime two-lane CommitHistory
	// shared with post-apply Watch invalidation. When nil, Start allocates a
	// term-local CommitHistory and reserves its memory in Memory.
	History *commithistory.CommitHistory
	// CatalogVersion is the catalog version already applied before the term,
	// or 0 before any catalog update.
	CatalogVersion logentry.LSN
	// ExternalCatalog reports that the shard applies catalog versions assigned
	// by an external Meta shard rather than advancing its catalog version to
	// its own entry LSN. When true, entries without an explicit target stamp
	// the shard's current catalog version in Entry.CatalogVersion.
	ExternalCatalog bool
	// ObjectIDs is the highest object ID that the instance gave before the
	// term.
	ObjectIDs uint64
	// ShardMapEpoch returns the epoch of the current ShardMap, which the
	// position of an event of EMIT ASYNC INTO holds, and ShardID is the ID
	// of the shard, which the event holds as the shard that committed it.
	// ShardMapEpoch is nil on a shard that sends no such event.
	ShardMapEpoch func() ids.ShardMapEpoch
	ShardID       ids.ShardID
	// Fences are the fences of the tenants of the shard before the term,
	// which LoadFences reads.
	Fences map[keyspace.Tenant]keyspace.TenantFence
	// FenceChanged, when it is not nil, gets the tenant of each entry that
	// sets or removes a fence, after the Adjudicator appended the entry:
	// fenced tells whether the tenant is fenced after it. The Adjudicator
	// calls it while it decides no other request, so it does not block.
	FenceChanged func(tenant keyspace.Tenant, fenced bool)
	// Metrics records the metrics. It is nil when no metric is recorded.
	Metrics Metrics
	// ReadChunk reads uncached 4,096-bit forward bitmap chunks and counters
	// from a state at or after a requested LSN. Required when commit
	// requests carry BitmapEdits or StreamOps; may be nil otherwise.
	ReadChunk commitrequest.ReadChunk
	// ReadState opens the reads of the keys and the ranges of the state of
	// the Streams that the Adjudicator does not hold. Required when commit
	// requests carry StreamOps or DomainOps; may be nil otherwise.
	ReadState commitrequest.ReadState
	// Extensions registers commit-point DomainExtension implementations invoked
	// serially against the Adjudicator's shared kvstage.Cache.
	Extensions []kvstage.DomainExtension
	// Consumers is what the Adjudicator of a shard whose Streams have
	// Consumers runs on. When it holds no value, the Streams of the shard
	// have no Consumers.
	Consumers opt.Val[ConsumersConfig]
	// SharedData is the limit of the data of the SHARED tables, which only
	// the Adjudicator of the Global Shard keeps.
	SharedData opt.Val[SharedDataConfig]
	// WaitApplied returns a channel that closes when the State Machine of
	// the shard applied the entry at an LSN, or stopped. A ticket whose
	// entry the Journal took lasts until it closes, and a run alone begins
	// once it closes for the last entry. The caches keep what an entry left
	// in them until then, whatever the pool of the caches of Memory holds.
	// When it is nil, a ticket ends at its release, a run alone begins at
	// once, and the caches take every entry as applied.
	WaitApplied func(logentry.LSN) <-chan struct{}

	// IsDiskFull reports whether free disk space is below the write-stop
	// threshold. Nil means the disk is never treated as full.
	IsDiskFull func() bool
	// DeletableUpTo returns the cutoff up to which age-based deletions may
	// remove data (min(W, D)). Required; Start panics when nil.
	DeletableUpTo func() ids.EpochMicros
	// DiskChanged returns a channel that closes on the next transition into or
	// out of DISK_FULL. Nil disables disk-change wake-ups while waiting for
	// room in the Journal.
	DiskChanged func() <-chan struct{}
	// StrictClientDiskFullPolicy causes writing requests that are not pure
	// StreamOp requests and leave DiskFullPolicy unset to fail immediately.
	StrictClientDiskFullPolicy bool

	// Memory, when it is not nil, is the budget of the memory of the node.
	// The history holds its memory in a CommitHistory account, and the caches
	// of the bitmap chunks, of the state of the Streams, and of the
	// schedulers of the Consumers hold theirs in AdjudicatorCaches accounts of
	// its pool of the caches. While that pool is over its limit, each of them
	// keeps itself within its part of the pool; see memlimit.Class.OverPart.
	// StopWaiting gives back what they hold.
	Memory *memlimit.Budget

	// Optional cache budget overrides; zero uses the default (or small-threshold)
	// budget for each cache.
	MaxHistoryBytes       int64
	MaxCounterDeleteBytes int64
	MaxHeldCounters       int
	FlushCounters         int
	MaxBitmapCacheBytes   int64
	MaxStreamCacheBytes   int64
	MaxConsumerSchedBytes int64
}

// ConsumersConfig is what the Adjudicator of a shard whose Streams have
// Consumers runs on.
type ConsumersConfig struct {
	// Source gives the Consumers of the Streams of the shard at a catalog
	// version.
	Source ConsumerSource
	// Ready gets the IDs of the Consumers that can deliver more events after
	// an entry: events wait for them, a redelivery became due, or a
	// settlement made room. The Adjudicator calls it while it decides no
	// other request, so it does not block.
	Ready func(consumers []ids.ObjectID)
	// NextDue gets the earliest deadlines that a committed request left, as
	// the NextDue of its answer, once the Journal committed its entry: the
	// earliest wall-clock deadline and the earliest end of an ack_wait on
	// clock.Mono. It must not block.
	NextDue func(due commitrequest.NextDue)
}

// SharedDataConfig is the limit of the data of the SHARED tables.
type SharedDataConfig struct {
	// MaxBytes is the limit of the bytes of the data of the SHARED tables.
	// The Adjudicator keeps no limit when it is not more than 0.
	MaxBytes int64
	// Applied gives the LSN of the last applied entry and the bytes that the
	// applied entries hold.
	Applied func() (logentry.LSN, int64)
}
