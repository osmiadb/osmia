package memlimit

import (
	"fmt"
	"iter"
)

// Kind classifies how a User participates in a Budget.
type Kind uint8

const (
	// Pooled users share the pools of a limited Budget and shrink together
	// under Reserved pressure.
	Pooled Kind = iota
	// Reserved users shrink the Pooled limits proportionally while counted
	// against the Budget.
	Reserved
	// Apart users have bounds independent of the pools; their Accounts track
	// live bytes without shrinking any pool.
	Apart
	// Unbounded users have no node-wide byte pool; their Accounts track live
	// bytes without shrinking any pool.
	Unbounded
)

// User identifies one category of node memory accounted by a Budget.
type User uint8

const (
	// Memtables tracks active and frozen memtables of all storage engines.
	Memtables User = iota
	// ColumnarChunkCache tracks decoded column chunks in the ChunkCache.
	ColumnarChunkCache
	// AdjudicatorCaches tracks the bitmap, stream, and consumer-scheduler
	// caches of the Adjudicators of shards led by the node.
	AdjudicatorCaches
	// CommitHistory tracks counted heap bytes across all commit histories.
	CommitHistory
	// BlockCache tracks the shared KV block cache.
	BlockCache
	// PinnedMemtables tracks pinned memtables held by snapshots.
	PinnedMemtables
	// WatchReadRecords tracks read records retained for active watches.
	WatchReadRecords
	// PlanCache tracks cached query plans.
	PlanCache
	// TableReaders tracks cached table reader state.
	TableReaders
	// ColumnarPartMeta tracks cached columnar part metadata.
	ColumnarPartMeta

	// StatementWorkingMemory inventories working memory of statements.
	StatementWorkingMemory
	// RequestBuffers inventories in-flight request buffers.
	RequestBuffers
	// DeliveryQueues inventories pending delivery queue buffers.
	DeliveryQueues
	// StreamMeta inventories stream metadata kept in memory.
	StreamMeta
	// BackupBuffers inventories backup staging buffers.
	BackupBuffers
	// CommitLogBuffers inventories commit log buffers. Keep last for Users
	// and Budget array sizing.
	CommitLogBuffers
)

// Rule describes the metric name, Budget Kind, and counting status of a User.
type Rule struct {
	Name    string
	Kind    Kind
	Counted bool
}

// Rule returns the static Rule of u.
func (u User) Rule() Rule {
	switch u {
	case Memtables:
		return Rule{Name: "memtables", Kind: Pooled, Counted: true}
	case ColumnarChunkCache:
		return Rule{Name: "columnar_chunk_cache", Kind: Pooled, Counted: true}
	case AdjudicatorCaches:
		return Rule{Name: "adjudicator_caches", Kind: Pooled, Counted: true}
	case CommitHistory:
		return Rule{Name: "commit_history", Kind: Reserved, Counted: true}
	case BlockCache:
		return Rule{Name: "block_cache", Kind: Apart, Counted: true}
	case PinnedMemtables:
		return Rule{Name: "pinned_memtables", Kind: Apart, Counted: true}
	case WatchReadRecords:
		return Rule{Name: "watch_read_records", Kind: Apart, Counted: true}
	case PlanCache:
		return Rule{Name: "plan_cache", Kind: Apart, Counted: true}
	case TableReaders:
		return Rule{Name: "table_readers", Kind: Apart, Counted: true}
	case ColumnarPartMeta:
		return Rule{Name: "columnar_part_meta", Kind: Apart, Counted: true}
	case StatementWorkingMemory:
		return Rule{Name: "statement_working_memory", Kind: Unbounded, Counted: false}
	case RequestBuffers:
		return Rule{Name: "request_buffers", Kind: Unbounded, Counted: false}
	case DeliveryQueues:
		return Rule{Name: "delivery_queues", Kind: Unbounded, Counted: false}
	case StreamMeta:
		return Rule{Name: "stream_meta", Kind: Unbounded, Counted: false}
	case BackupBuffers:
		return Rule{Name: "backup_buffers", Kind: Unbounded, Counted: false}
	case CommitLogBuffers:
		return Rule{Name: "commit_log_buffers", Kind: Unbounded, Counted: false}
	}
	panic(fmt.Sprintf("memlimit: unknown user %d", u))
}

// Users returns an iterator over every defined User in canonical order.
func Users() iter.Seq[User] {
	return func(yield func(User) bool) {
		for u := Memtables; u <= CommitLogBuffers; u++ {
			if !yield(u) {
				return
			}
		}
	}
}
