package base

import (
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Fixed holds the fixed values of the storage engine. A size is in bytes, and
// a speed is in bytes for each second. The storage engine reads them once,
// with LoadFixed, when it opens.
type Fixed struct {
	MemtableSize               int64
	MemtableRangeDeletionsMax  int64
	DataFileSizeTarget         int64
	DataBlockSizeTarget        int64
	BaseSize                   int64
	LevelMultiplier            int64
	Level0RunsMax              int64
	Level0MergeRuns            int64
	OverlapMax                 int64
	DataFileSlicesMax          int64
	ExtraSlicesMax             int64
	LargeValueThreshold        int64
	ValueSplitMin              int64
	ValueFileSizeTarget        int64
	ValueChunkSize             int64
	RewriteStartAge            time.Duration
	RewriteUrgentAge           time.Duration
	OldVersionRewriteStartAge  time.Duration
	OldVersionRewriteUrgentAge time.Duration
	SyncInterval               int64
	BackgroundSpeed            int64
	PinnedMemtableMemoryMax    int64
	BlockCacheSize             int64
	OpenFilesMax               int64
	RoomRetryInterval          time.Duration
}

// LoadFixed returns the fixed values. memoryBudget is the memory that the
// owner gives the store, in bytes. The size of the block cache comes from it.
// 0, a negative budget, and math.MaxInt64, which is the memory limit of the
// Go runtime when there is no limit, mean no budget.
//
// In the test-only build, when a test turns the small thresholds on, the
// sizes and the counts that grow with the data take small values, so that a
// test reaches the behavior at each of them with little data. The small
// values keep the ratios of the values: the base size is four memtables, and
// the limit of the overlap is ten data files. A memtable counts the chunks of
// its memory, which are 4 KiB at the least: the small memtable is full when
// it takes a chunk after its first two, so that it holds a few KiB of
// batches. So a run with the small thresholds flushes full memtables between
// the checkpoints of a server, and the least amount to split is less than
// the bytes of such a memtable, so that a flush splits large values. The other values stay: the
// counts that are already small, the multiplier, the times,
// which a test moves with its clock, and the background speed.
func LoadFixed(memoryBudget int64) Fixed {
	small := testport.Threshold
	cache := storagefixed.BlockCacheSizeWithoutMemoryLimit
	if memoryBudget > 0 && memoryBudget != math.MaxInt64 {
		cache = memoryBudget / storagefixed.BlockCacheSizeMemoryLimitDivisor
	}
	return Fixed{
		MemtableSize:               small(storagefixed.MemtableSize, 12<<10),
		MemtableRangeDeletionsMax:  small(storagefixed.MemtableRangeDeletionsMax, 4),
		DataFileSizeTarget:         small(storagefixed.DataFileSizeTarget, 16<<10),
		DataBlockSizeTarget:        small(storagefixed.DataBlockSizeTarget, 256),
		BaseSize:                   small(storagefixed.BaseSize, 48<<10),
		LevelMultiplier:            storagefixed.LevelMultiplier,
		Level0RunsMax:              storagefixed.Level0RunsMax,
		Level0MergeRuns:            storagefixed.Level0MergeRuns,
		OverlapMax:                 small(storagefixed.OverlapMax, 160<<10),
		DataFileSlicesMax:          storagefixed.DataFileSlicesMax,
		ExtraSlicesMax:             small(storagefixed.ExtraSlicesMax, 64),
		LargeValueThreshold:        LargeValueThreshold(),
		ValueSplitMin:              small(storagefixed.ValueSplitMin, 2<<10),
		ValueFileSizeTarget:        small(storagefixed.ValueFileSizeTarget, 64<<10),
		ValueChunkSize:             small(storagefixed.ValueChunkSize, 1<<10),
		RewriteStartAge:            storagefixed.RewriteStartAge,
		RewriteUrgentAge:           storagefixed.RewriteUrgentAge,
		OldVersionRewriteStartAge:  storagefixed.OldVersionRewriteStartAge,
		OldVersionRewriteUrgentAge: storagefixed.OldVersionRewriteUrgentAge,
		SyncInterval:               small(storagefixed.SyncInterval, 4<<10),
		BackgroundSpeed:            storagefixed.BackgroundSpeed,
		PinnedMemtableMemoryMax:    small(storagefixed.PinnedMemtableMemoryMax, 256<<10),
		BlockCacheSize:             small(cache, 64<<10),
		OpenFilesMax:               small(storagefixed.OpenFilesMax, 8),
		RoomRetryInterval:          storagefixed.RoomRetryInterval,
	}
}

// LargeValueThreshold returns the threshold of a large value, as LoadFixed
// gives it: a value with at least these bytes is a large value. A batch of
// the owner reads it to keep each large value apart from its other bytes.
func LargeValueThreshold() int64 {
	return testport.Threshold(storagefixed.LargeValueThreshold, 256)
}
