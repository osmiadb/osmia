package engine

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// invariant of the storage engine, so that a test shows that the check of
// that invariant reports the break. The release build has none of them.
const (
	// defectFlushDropsAnItem makes the flush leave out the first item that
	// it would write, and still write the applied record of the memtable
	// (SE-1).
	defectFlushDropsAnItem = "flush_drops_an_item"
	// defectSnapshotReadsLaterBatches makes a snapshot read the batches that
	// a Write added to its memtables after the snapshot (SE-2).
	defectSnapshotReadsLaterBatches = "snapshot_reads_later_batches"
	// defectMergeKeepsOlderItem makes a merge keep the item of the oldest
	// source of a key (SE-3).
	defectMergeKeepsOlderItem = "merge_keeps_older_item"
	// defectSlicePastItsFile gives each new data file a slice that reaches
	// one key past the largest key of the file (SE-4).
	defectSlicePastItsFile = "slice_past_its_file"
	// defectKeyRangeMissesKey drops the smallest key of each new data file
	// that has at least two keys from its KeyRanges (SE-4).
	defectKeyRangeMissesKey = "key_range_misses_key"
	// defectRefToMissingValueFile makes each value reference that a step
	// writes name a value file that the state does not hold (SE-7).
	defectRefToMissingValueFile = "ref_to_missing_value_file"
	// defectFlushRecordsNoDeletionTime makes the flush record no time of a
	// range deletion on a data file that the range deletion holds in part
	// (SE-8).
	defectFlushRecordsNoDeletionTime = "flush_records_no_deletion_time"
	// defectBoundOfRawBytes makes the bound of the bytes of a step count
	// only the raw bytes of its input, with no overhead of an item or of a
	// file (SE-11).
	defectBoundOfRawBytes = "bound_of_raw_bytes"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
