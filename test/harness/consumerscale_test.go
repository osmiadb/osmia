//go:build osmiatest

package harness_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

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
// many tenants, within the error.
func TestScaleTheMemoryOfTheConsumersDoesNotGrowWithIdleTenants(t *testing.T) {
	skipScaleWithRace(t)
	m, err := harness.MeasureConsumerMemory(harness.Context(t), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the memory of the Consumers: %s", m)
	if err := m.Check(scaleHeapError); err != nil {
		t.Error(err)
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
	d, err := harness.MeasureConsumerDisk(harness.Context(t), t.TempDir())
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

// TestScaleTheDiskOfTheConsumersReadsTheSameBytesWhereverACheckpointFalls
// forces the order of the checkpoints that breaks a measure of the disk
// whose rounds end in different shapes: a flush of every shard after the
// events of each round of the second half, as a checkpoint that falls there
// makes, and none in the first half. Each round reads the same bytes of the
// data directory as a measure without the flushes, so where a checkpoint
// falls adds or takes away no run of level 0 in any round.
func TestScaleTheDiskOfTheConsumersReadsTheSameBytesWhereverACheckpointFalls(t *testing.T) {
	skipScaleWithRace(t)
	plain, err := harness.MeasureConsumerDisk(harness.Context(t), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	half := len(plain.Bytes) / 2
	flushed, err := harness.MeasureConsumerDiskWithFlushes(harness.Context(t), t.TempDir(), func(round int) bool { return round >= half })
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(flushed.Bytes, plain.Bytes) {
		t.Errorf("with a flush of every shard after the events of each of the last %d rounds, the bytes of the data directory after each round are %v, not %v as without them", len(plain.Bytes)-half, flushed.Bytes, plain.Bytes)
	}
}
