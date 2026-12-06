package columnar

import "github.com/osmiadb/osmia/internal/testkit/testport"

// limits are the fixed values of the Columnar Store, each with its value of
// the small thresholds of the test-only build.
type limits struct {
	// rowGroupRows and rowGroupBytes end a row group: at this many rows, or
	// when its rows count for this many bytes.
	rowGroupRows  int
	rowGroupBytes int64
	// flushBytes is the bytes of the rows in the MemParts of a shard at
	// which the State Machine flushes them, after an entry.
	flushBytes int64
	// mergeParts is the number of the unmerged parts of a day at which a
	// merge of the day starts, priorityParts the number at which the merge
	// does not wait for the background speed, and stallParts the number at
	// which the appends of the shard wait for the merge.
	mergeParts, priorityParts, stallParts int
	// targetBytes is the size of the rows of a part of a merge, and
	// tenantBytes the size of the rows of one tenant at which the tenant
	// gets parts of its own.
	targetBytes, tenantBytes int64
}

// loadLimits returns the limits of the build and of the small thresholds.
func loadLimits() limits {
	return limits{
		rowGroupRows:  int(testport.Threshold(rowGroupRowsMax, 128)),
		rowGroupBytes: testport.Threshold(4<<20, 4<<10),
		flushBytes:    testport.Threshold(flushMax, smallFlushMax),
		mergeParts:    int(testport.Threshold(4, 2)),
		priorityParts: int(testport.Threshold(32, 4)),
		stallParts:    int(testport.Threshold(64, 8)),
		targetBytes:   testport.Threshold(64<<20, 16<<10),
		tenantBytes:   testport.Threshold(16<<20, 4<<10),
	}
}

// RowValueMax is the most bytes of the value of one row that the Columnar
// Store takes. The Query Processor refuses a larger row long before this
// bound, which only keeps the chunks of a row group within chunkRawMax.
const RowValueMax = 16 << 20

// flushMax is the bytes of the rows in the MemParts of a shard at which the
// shard flushes them, and smallFlushMax its value of the small thresholds.
const (
	flushMax      = 4 << 20
	smallFlushMax = 4 << 10
)

// nodeShardsMax is the most shards of a node.
const nodeShardsMax = 64

// The node-wide limits of a Pool.
const (
	// memoryMax is the memory of the MemParts of all the shards at which
	// the appends wait. It holds the most shards of a node, each with its
	// MemParts just under a flush. With less, every shard could stay under
	// its flush while the node holds the limit, and the appends would wait
	// for a checkpoint.
	memoryMax      = nodeShardsMax * flushMax
	smallMemoryMax = nodeShardsMax * smallFlushMax
	// cacheMax is the most memory of the cache of the chunks, and the
	// cache takes an eighth of the memory budget when that is smaller.
	cacheMax      = 64 << 20
	smallCacheMax = 64 << 10
)
