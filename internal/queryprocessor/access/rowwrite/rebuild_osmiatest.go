//go:build osmiatest

package rowwrite

import "sync/atomic"

var (
	rebuildRowsCalls     atomic.Int64
	rebuildPeakCellBytes atomic.Int64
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
