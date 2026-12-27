//go:build osmiatest

package codec

import (
	"crypto/sha256"
	"fmt"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
)

// cellSplitMin holds the active test threshold for external cell splitting.
// Zero keeps cell splitting off.
var cellSplitMin atomic.Int64

func cellSplitThreshold() int { return int(cellSplitMin.Load()) }

// SetCellSplitForTest sets the external cell split threshold in osmiatest
// builds (0 disables splitting) and returns a restore function.
func SetCellSplitForTest(minBytes int) func() {
	if minBytes != 0 && minBytes < rowvalue.MarkStringPrefixBytes {
		panic(fmt.Sprintf("codec: cell split threshold %d below string prefix %d", minBytes, rowvalue.MarkStringPrefixBytes))
	}
	prev := cellSplitMin.Swap(int64(minBytes))
	return func() { cellSplitMin.Store(prev) }
}

func verifyCellDigest(cellKey, payload []byte, m rowvalue.Mark) error {
	if sum := sha256.Sum256(payload); sum != m.SHA256 {
		return diskerr.Corrupted(fmt.Errorf("external row_cell %x SHA-256 mismatch against mark", cellKey))
	}
	return nil
}
