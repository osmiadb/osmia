//go:build osmiatest

package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// With the defect plan_cache_crosses_tenants, a statement that takes its
// plan from the cache runs in the tenant of the request that filled the
// entry: the run of the tenant b reads and writes the rows of the tenant a,
// and differs from a bind in its own transaction.
func TestDefectPlanCacheCrossesTenants(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	a, b, _, _ := setUpCacheObjects(t, l)
	testport.SetDefect(plancache.DefectCrossesTenants, true)
	t.Cleanup(func() { testport.SetDefect(plancache.DefectCrossesTenants, false) })
	plans := &plancache.Cache{}
	differ := 0
	for _, c := range cacheCases() {
		runCached(t, l, plans, a, c)
		if runCached(t, l, plans, b, c) != runCached(t, l, &plancache.Cache{}, b, c) {
			differ++
		}
	}
	if differ == 0 {
		t.Fatal("with the defect, each statement of the tenant b runs as a bind in its own transaction does")
	}
}
