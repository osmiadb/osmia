//go:build osmiatest

package queryprocessor

import "github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"

type planCacheCounts struct {
	hits, misses uint64
}

func readPlanCacheCounts(c *plancache.Cache) (planCacheCounts, bool) {
	s := c.ReadStats()
	return planCacheCounts{hits: s.Hits, misses: s.Misses}, true
}
