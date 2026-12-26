//go:build osmiatest

package rowwrite

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

var (
	rebuildRowsCalls     atomic.Int64
	rebuildPeakCellBytes atomic.Int64
	testRebuildCellLimit atomic.Int64
)

func recordRebuildRowsCall() { rebuildRowsCalls.Add(1) }

func recordRebuildCellBytes(n int64) {
	for {
		cur := rebuildPeakCellBytes.Load()
		if n <= cur || rebuildPeakCellBytes.CompareAndSwap(cur, n) {
			return
		}
	}
}

func rebuildCellLimit() int64 {
	if n := testRebuildCellLimit.Load(); n > 0 {
		return n
	}
	return account.MemoryMax
}

// SetRebuildCellLimitForTest overrides the per-row BuildAgain cell memory
// limit in osmiatest builds and returns a restore function.
func SetRebuildCellLimitForTest(limit int64) func() {
	prev := testRebuildCellLimit.Swap(limit)
	return func() { testRebuildCellLimit.Store(prev) }
}

// ResetRebuildStatsForTest zeroes BuildAgain row-stream counters and peak
// simultaneously held cell bytes in osmiatest builds.
func ResetRebuildStatsForTest() {
	rebuildRowsCalls.Store(0)
	rebuildPeakCellBytes.Store(0)
}

// RebuildStatsForTest returns the BuildAgain Rows call count and peak
// simultaneously held external cell bytes recorded since the last reset.
func RebuildStatsForTest() (calls, peakCellBytes int64) {
	return rebuildRowsCalls.Load(), rebuildPeakCellBytes.Load()
}
