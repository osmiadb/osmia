//go:build osmiatest

package statstore

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestSmallThresholdsShrinkOverflowCaps(t *testing.T) {
	testport.SetSmallThresholds(false)
	if got := maxPairsPerPeriod(); got != MaxPairsPerPeriod {
		t.Fatalf("release maxPairsPerPeriod() = %d, want %d", got, MaxPairsPerPeriod)
	}
	if got := maxTenantsPerPeriod(); got != MaxTenantsPerPeriod {
		t.Fatalf("release maxTenantsPerPeriod() = %d, want %d", got, MaxTenantsPerPeriod)
	}

	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	if got := maxPairsPerPeriod(); got != smallMaxPairsPerPeriod {
		t.Fatalf("small maxPairsPerPeriod() = %d, want %d", got, smallMaxPairsPerPeriod)
	}
	if got := maxTenantsPerPeriod(); got != smallMaxTenantsPerPeriod {
		t.Fatalf("small maxTenantsPerPeriod() = %d, want %d", got, smallMaxTenantsPerPeriod)
	}

	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	// Flip the global threshold after opening the shard; cached caps must hold
	// steady without consulting testport.Threshold under s.mu.
	testport.SetSmallThresholds(false)
	if got := ts.coord.shards[ts.id].maxPairs; got != smallMaxPairsPerPeriod {
		t.Fatalf("shard maxPairs = %d, want %d", got, smallMaxPairsPerPeriod)
	}
	if got := ts.coord.shards[ts.id].tenant.maxTenants; got != smallMaxTenantsPerPeriod {
		t.Fatalf("shard maxTenants = %d, want %d", got, smallMaxTenantsPerPeriod)
	}

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)
	stmtBefore := testport.SceneCount(testport.StatementStatsOverflowOther)
	for i := range smallMaxPairsPerPeriod + 2 {
		rec.RecordStatement(makeSampleN(p0, i, fmt.Sprintf("SELECT %d", i), 10, 0, opt.None[string]()))
	}
	if got := testport.SceneCount(testport.StatementStatsOverflowOther) - stmtBefore; got != 2 {
		t.Fatalf("StatementStatsOverflowOther delta = %d, want 2", got)
	}
	if got := ts.coord.Metrics()[0].PeriodPairs; got != smallMaxPairsPerPeriod {
		t.Fatalf("PeriodPairs = %d, want %d", got, smallMaxPairsPerPeriod)
	}

	tenantBefore := testport.SceneCount(testport.TenantStatsOverflowOther)
	for i := range smallMaxTenantsPerPeriod + 3 {
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
			Tenant:          keyspace.ForTenant(ids.TenantTypeID(1), fmt.Sprintf("tn-%d", i)),
			PeriodStart:     p0,
			ExecutionTimeUs: 5,
		})
	}
	if got := testport.SceneCount(testport.TenantStatsOverflowOther) - tenantBefore; got != 3 {
		t.Fatalf("TenantStatsOverflowOther delta = %d, want 3", got)
	}
	if got := ts.coord.TenantMetrics()[0].PeriodTenants; got != smallMaxTenantsPerPeriod {
		t.Fatalf("PeriodTenants = %d, want %d", got, smallMaxTenantsPerPeriod)
	}
}
