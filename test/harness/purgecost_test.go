package harness_test

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// TestMeasurePurgeCostKeepsTenTimesAsManyRangeDeletions runs the measure of
// the cost of the range deletions of PURGE TENANT. The storage engine keeps
// one range deletion at the first measure, and PurgeCostFactor times as many
// at the second, in each run.
func TestMeasurePurgeCostKeepsTenTimesAsManyRangeDeletions(t *testing.T) {
	c, err := harness.MeasurePurgeCost(harness.Context(t), executors(t))
	if err != nil {
		t.Fatal(err)
	}
	if c.Before.RangeDeletions != 1 || c.After.RangeDeletions != harness.PurgeCostFactor {
		t.Errorf("the measure kept %d and then %d range deletions, want 1 and then %d", c.Before.RangeDeletions, c.After.RangeDeletions, harness.PurgeCostFactor)
	}
	t.Log(c)
}
