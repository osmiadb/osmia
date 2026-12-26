//go:build osmiatest

package kv_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestTheMemtablesOfA64ShardNodeStayWithinItsBudget runs the test of
// TestTheMemtablesOfManyStoresStayWithinTheLimitOfThePool on the 64 stores
// of a node with a memory budget of 512 MiB, whose pool of the memtables
// takes the limit of its budget, with the small thresholds.
func TestTheMemtablesOfA64ShardNodeStayWithinItsBudget(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	const budget = 512 << 20
	f := base.LoadFixed(budget)
	checkMemtablesOfThePool(t, f, func() *kv.Pool {
		b := memlimit.NewBudget(budget)
		return kv.NewPool(kv.PoolOptions{MemoryBudget: budget, Memtables: b.Memtables(), MemtableAccount: b.Account(memlimit.Memtables)})
	})
}
