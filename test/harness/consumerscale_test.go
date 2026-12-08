//go:build osmiatest

package harness_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// scaleHeapError is the error of a measure of the live heap: two measures of
// the same work on two nodes differ by up to about 120 KiB from run to run.
const scaleHeapError = 256 << 10

// skipScaleWithRace skips a test of the scale with the race detector, which
// changes the memory and the time that it measures. The test runs in the
// build without it.
func skipScaleWithRace(t *testing.T) {
	t.Helper()
	if raceDetector {
		t.Skip("the race detector changes the memory and the time of a measure of the scale")
	}
}

// TestScaleTheMemoryOfTheConsumersDoesNotGrowWithIdleTenants measures the
// live heap of a node that restarted after the same work with ten times as
// many tenants whose events were all ACKed: it stays within the error of
// the measure. The growth with tenants whose events wait, each with an
// ordering key of its own, is at most ten times as much with ten times as
// many tenants, plus the error.
func TestScaleTheMemoryOfTheConsumersDoesNotGrowWithIdleTenants(t *testing.T) {
	skipScaleWithRace(t)
	m, err := harness.MeasureConsumerMemory(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the memory of the Consumers: %s", m)
	if grown := m.Idle[1] - m.Idle[0]; grown > scaleHeapError {
		t.Errorf("with %d times as many idle tenants, the live heap grew by %d bytes, more than the error of %d bytes", harness.ConsumerScaleFactor, grown, scaleHeapError)
	}
	if limit := harness.ConsumerScaleFactor*max(m.Active[0], 0) + scaleHeapError; m.Active[1] > limit {
		t.Errorf("with %d times as many active tenants, the live heap grew by %d bytes, more than %d times the %d bytes with fewer plus the error", harness.ConsumerScaleFactor, m.Active[1], harness.ConsumerScaleFactor, m.Active[0])
	}
}

// TestScaleTheDiskOfTheConsumersStaysBoundedWithOutOfOrderAcks emits and
// settles events round after round, with ACKs out of their order and TERMs
// into DLQs that delete their old events: the bytes of the data directory in
// the second half of the rounds stay within half again of the most in the
// first half, and the Stream layer compacts segments that the ACKs left
// partly deleted.
func TestScaleTheDiskOfTheConsumersStaysBoundedWithOutOfOrderAcks(t *testing.T) {
	skipScaleWithRace(t)
	d, err := harness.MeasureConsumerDisk(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the bytes of the data directory after each round: %v; segments compacted: %d", d.Bytes, d.Compacted)
	half := len(d.Bytes) / 2
	first, second := slices.Max(d.Bytes[:half]), slices.Max(d.Bytes[half:])
	if second > first+first/2 {
		t.Errorf("the data directory grew from at most %d bytes in the first %d rounds to %d bytes in the next %d", first, half, second, len(d.Bytes)-half)
	}
	if d.Compacted == 0 {
		t.Error("the Stream layer compacted no segment, so the measure does not check the compaction of the segments that ACKs out of order leave partly deleted")
	}
}
