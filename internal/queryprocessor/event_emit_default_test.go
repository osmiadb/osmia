//go:build !osmiatest

package queryprocessor

import "github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"

type planCacheCounts struct {
	hits, misses uint64
}

func readPlanCacheCounts(*plancache.Cache) (planCacheCounts, bool) {
	return planCacheCounts{}, false
}
