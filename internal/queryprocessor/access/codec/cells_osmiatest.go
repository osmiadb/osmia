//go:build osmiatest

package codec

import (
	"crypto/sha256"
	"fmt"
	"math"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const smallCellSplitThreshold = 512

// cellSplitMin holds an optional test override (none follows
// testport.Threshold; Some(0) forces splitting off; Some(n) splits at n bytes).
var (
	cellSplitMu  sync.Mutex
	cellSplitMin opt.Val[int]
)

func cellSplitThreshold() int {
	cellSplitMu.Lock()
	override, hasOverride := cellSplitMin.Get()
	cellSplitMu.Unlock()
	if hasOverride {
		return override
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
	cellSplitMu.Lock()
	prev := cellSplitMin
	cellSplitMin = opt.Some(minBytes)
	cellSplitMu.Unlock()
	return func() {
		cellSplitMu.Lock()
		cellSplitMin = prev
		cellSplitMu.Unlock()
	}
}

func verifyCellDigest(cellKey, payload []byte, m rowvalue.Mark) error {
	if sum := sha256.Sum256(payload); sum != m.SHA256 {
		return diskerr.Corrupted(fmt.Errorf("external row_cell %x SHA-256 mismatch against mark", cellKey))
	}
	return nil
}
