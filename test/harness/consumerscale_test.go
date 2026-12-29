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

// maxManifestCursorDiff bounds the per-round difference in manifest bytes
// between two ConsumerDisk runs caused by the KV level compaction round-robin
// cursor key length depending on which key sits at the split boundary, while
// still catching an extra manifest file entry or manifest leak.
const maxManifestCursorDiff = 64

// TestScaleTheDiskOfTheConsumersStaysBoundedWithOutOfOrderAcks emits and
// settles events round after round, with ACKs out of their order and TERMs
// into DLQs that delete their old events: the bytes of the data directory in
// the second half of the rounds stay within half again of the most in the
// first half, and the Stream layer compacts segments that the ACKs left
// partly deleted. A second measure forces the order of the checkpoints that
// would break the halves if the shape of a round depended on it: a flush of
// every shard after the events of each round of the second half, as a
// checkpoint that falls there makes, and none in the first half. Its total
// bytes stay within the same growth bound, its non-manifest bytes match the
// first measure byte-for-byte in every round, and its manifest bytes stay
// within maxManifestCursorDiff bytes of the first measure in every round so
// a single compaction cursor key length difference does not fail the test.
func TestScaleTheDiskOfTheConsumersStaysBoundedWithOutOfOrderAcks(t *testing.T) {
	skipScaleWithRace(t)
	d, err := harness.MeasureConsumerDisk(harness.Context(t), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the bytes of the data directory after each round: total=%v data=%v manifest=%v; segments compacted: %d", d.Bytes, d.DataBytes, d.ManifestBytes, d.Compacted)
	half := len(d.Bytes) / 2
	first, second := slices.Max(d.Bytes[:half]), slices.Max(d.Bytes[half:])
	if second > first+first/2 {
		t.Errorf("the data directory grew from at most %d bytes in the first %d rounds to %d bytes in the next %d", first, half, second, len(d.Bytes)-half)
	}
	if d.Compacted == 0 {
		t.Error("the Stream layer compacted no segment, so the measure does not check the compaction of the segments that ACKs out of order leave partly deleted")
	}
	flushed, err := harness.MeasureConsumerDiskWithFlushes(harness.Context(t), t.TempDir(), func(round int) bool { return round >= half })
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("with a flush of every shard after the events of each of the last %d rounds: total=%v data=%v manifest=%v; segments compacted: %d", len(d.Bytes)-half, flushed.Bytes, flushed.DataBytes, flushed.ManifestBytes, flushed.Compacted)
	if len(flushed.Bytes) != len(d.Bytes) {
		t.Fatalf("with a flush of every shard after the events of each of the last %d rounds, measured %d rounds, want %d", len(d.Bytes)-half, len(flushed.Bytes), len(d.Bytes))
	}
	flushedFirst, flushedSecond := slices.Max(flushed.Bytes[:half]), slices.Max(flushed.Bytes[half:])
	if flushedSecond > flushedFirst+flushedFirst/2 {
		t.Errorf("with a flush of every shard after the events of each of the last %d rounds, the data directory grew from at most %d bytes in the first %d rounds to %d bytes in the next %d", len(d.Bytes)-half, flushedFirst, half, flushedSecond, len(d.Bytes)-half)
	}
	if !slices.Equal(flushed.DataBytes, d.DataBytes) {
		t.Errorf("with a flush of every shard after the events of each of the last %d rounds, the non-manifest bytes of the data directory after each round are %v, not %v as without them", len(d.Bytes)-half, flushed.DataBytes, d.DataBytes)
	}
	if len(flushed.ManifestBytes) != len(d.ManifestBytes) {
		t.Errorf("with a flush of every shard after the events of each of the last %d rounds, measured %d manifest rounds, want %d", len(d.Bytes)-half, len(flushed.ManifestBytes), len(d.ManifestBytes))
	} else {
		for round := range d.ManifestBytes {
			diff := max(flushed.ManifestBytes[round], d.ManifestBytes[round]) - min(flushed.ManifestBytes[round], d.ManifestBytes[round])
			if diff > maxManifestCursorDiff {
				t.Errorf("with a flush of every shard after the events of each of the last %d rounds, the manifest bytes in round %d are %d, differing from %d without them by %d bytes (limit %d)", len(d.Bytes)-half, round, flushed.ManifestBytes[round], d.ManifestBytes[round], diff, maxManifestCursorDiff)
			}
		}
	}
}
