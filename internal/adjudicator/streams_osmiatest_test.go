//go:build osmiatest

package adjudicator

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// With the small thresholds, the cache of the state of the Streams of an
// Adjudicator has the small budget, so a test drops its items soon.
func TestTheSmallThresholdsGiveTheCacheOfTheStreamsASmallBudget(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	if got := newStreamEnv(0).a.streams.cache.MaxBytes(); got != smallStreamCacheBytes {
		t.Fatalf("the budget is %d bytes, want %d", got, smallStreamCacheBytes)
	}
	testport.SetSmallThresholds(false)
	if got := newStreamEnv(0).a.streams.cache.MaxBytes(); got != maxStreamCacheBytes {
		t.Fatalf("the budget after the small thresholds went off is %d bytes, want %d", got, maxStreamCacheBytes)
	}
}
