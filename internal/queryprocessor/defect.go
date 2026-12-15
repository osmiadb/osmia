package queryprocessor

import "github.com/osmiadb/osmia/internal/testkit/testport"

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// rule of the snapshots, the idempotency records, or the Schedules that the
// Query Processor keeps, so that a test shows that the check of that rule
// reports the break. The release build has none of them.
const (
	// defectStaleSnapshot gives a transaction that does not run alone, or a
	// query, the view of the state that the leader took for the snapshot
	// before it. That view can miss the last commit, so a transaction or a
	// query that starts after a commit returned can read the state without
	// it.
	defectStaleSnapshot = "snapshot_misses_last_commit"
	// defectRecordIgnored makes the leader take each record of an
	// idempotency key for an expired one, so that a request whose key has a
	// valid record runs again.
	defectRecordIgnored = "idempotency_record_ignored"
	// defectResumeKeepsAnchor makes RESUME SCHEDULE keep the anchor from
	// before the pause, so the firing counts the scheduled times that passed
	// while the Schedule was paused.
	defectResumeKeepsAnchor = "schedule_fires_past_ticks_on_resume"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
