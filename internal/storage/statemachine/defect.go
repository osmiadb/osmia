package statemachine

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// invariant of the State Machine, so that a test shows that the check of
// that invariant reports the break. The release build has none of them.
const (
	// defectWrongTableValue, defectWrongStreamEvent, and
	// defectEventsWithoutTableChanges make every Machine of the process
	// write the same wrong state, so a replay through a Machine builds that
	// wrong state too, and only a check that does not use a Machine sees
	// it.

	// defectWrongTableValue writes each value of a TablePut with one more
	// byte at its end.
	defectWrongTableValue = "wrong_table_value"
	// defectWrongStreamEvent writes each event of a StreamAppend with one
	// more byte at its end.
	defectWrongStreamEvent = "wrong_stream_event"
	// defectEventsWithoutTableChanges writes only the events of an entry
	// that has an event, and drops the table changes of the entry.
	defectEventsWithoutTableChanges = "events_without_table_changes"
	// defectSnapshotKeepsStaleState keeps the leader time and the catalog
	// version of the Machine from before an install of a snapshot.
	defectSnapshotKeepsStaleState = "snapshot_keeps_stale_state"
	// defectSkipMarkOnWrite writes a row of a sealed Row ID with no mark.
	defectSkipMarkOnWrite = "cpart_skip_mark_on_write"
	// defectUnlinkedWhilePinned lets a View not hold the files of its state.
	defectUnlinkedWhilePinned = "cpart_unlinked_while_pinned"
	// defectReadSkipsChecksums makes a rewrite whose read of its file
	// failed its checksum write no file, so that its install retires the
	// file. The node turns off the stop of the process with it.
	defectReadSkipsChecksums = "cpart_read_skips_checksums"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
