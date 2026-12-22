package base

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
)

func TestTheReleaseBuildHasTheFixedValuesOfTheList(t *testing.T) {
	f := LoadFixed(0)
	if f.MemtableSize != storagefixed.MemtableSize || f.BaseSize != storagefixed.BaseSize ||
		f.BlockCacheSize != storagefixed.BlockCacheSizeWithoutMemoryLimit ||
		f.RewriteUrgentAge != storagefixed.RewriteUrgentAge ||
		f.OldVersionRewriteStartAge != storagefixed.OldVersionRewriteStartAge ||
		f.OldVersionRewriteUrgentAge != storagefixed.OldVersionRewriteUrgentAge ||
		f.OpenFilesMax != storagefixed.OpenFilesMax {
		t.Errorf("LoadFixed = %+v, want the values of the list", f)
	}
	if f.BaseSize != 4*f.MemtableSize {
		t.Errorf("the base size is %d, want four memtables of %d", f.BaseSize, f.MemtableSize)
	}
}

func TestTheBlockCacheIsAQuarterOfTheMemoryBudget(t *testing.T) {
	if got := LoadFixed(4 << 30).BlockCacheSize; got != 1<<30 {
		t.Errorf("the block cache with a memory budget of 4 GiB is %d bytes, want 1 GiB", got)
	}
}

// TestNoMemoryBudgetGivesTheCacheOfTheBuild passes the values that mean no
// budget: 0, a negative budget, and the memory limit of the Go runtime when
// it has no limit.
func TestNoMemoryBudgetGivesTheCacheOfTheBuild(t *testing.T) {
	for _, budget := range []int64{0, -1, math.MaxInt64} {
		if got := LoadFixed(budget).BlockCacheSize; got != storagefixed.BlockCacheSizeWithoutMemoryLimit {
			t.Errorf("the block cache with the memory budget %d is %d bytes, want %d", budget, got, storagefixed.BlockCacheSizeWithoutMemoryLimit)
		}
	}
}
