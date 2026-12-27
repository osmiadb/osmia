//go:build osmiatest

package codec

import (
	"crypto/sha256"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const smallCellSplitThreshold = 512

// cellSplitMin holds an optional test override shifted by +1 (0 means follow
// testport.Threshold, 1 means force splitting off, n+1 means split at n bytes).
var cellSplitMin atomic.Int64

func cellSplitThreshold() int {
	if v := cellSplitMin.Load(); v > 0 {
		return int(v - 1)
	}
	if thr := testport.Threshold(math.MaxInt64, smallCellSplitThreshold); thr < math.MaxInt64 {
		return int(thr)
	}
	return 0
}

// SetCellSplitForTest sets the external cell split threshold in osmiatest
// builds (0 disables splitting) and returns a restore function.
func SetCellSplitForTest(minBytes int) func() {
	if minBytes != 0 && minBytes < rowvalue.MarkStringPrefixBytes {
		panic(fmt.Sprintf("codec: cell split threshold %d below string prefix %d", minBytes, rowvalue.MarkStringPrefixBytes))
	}
	prev := cellSplitMin.Swap(int64(minBytes) + 1)
	return func() { cellSplitMin.Store(prev) }
}

func verifyCellDigest(cellKey, payload []byte, m rowvalue.Mark) error {
	if sum := sha256.Sum256(payload); sum != m.SHA256 {
		return diskerr.Corrupted(fmt.Errorf("external row_cell %x SHA-256 mismatch against mark", cellKey))
	}
	return nil
}
