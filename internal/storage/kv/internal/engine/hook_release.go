//go:build !osmiatest

package engine

// stepDone does nothing in the release build. In the test-only build, it
// gives the counts of a merge or a push-down to a test.
func stepDone(mergeStats) {}

// rewriteDone does nothing in the release build. In the test-only build, it
// gives the counts of a rewrite to a test.
func rewriteDone(rewriteStats) {}

// valueDone does nothing in the release build. In the test-only build, it
// gives the counts of a rewrite of a value file to a test.
func valueDone(valueStats) {}

// hook does nothing in the release build. In the test-only build, it runs
// the hook of a test at a point of the switch of a flush.
func hook(swapPoint) {}

// beforeBounds does nothing in the release build. In the test-only build, it
// runs the hook of a test inside summarizeState.
func beforeBounds() {}

// liveScanned does nothing in the release build. In the test-only build, it
// runs the hook of a test after the check of the liveness of the rewrite of a
// value file, before the rewrite takes the lock of the steps again.
func liveScanned() {}

// woken does nothing in the release build. In the test-only build, it runs
// the hook of a test when a wait ends.
func woken() {}

// The release build has no deliberate defect. The test-only build has
// variables in their place.
const (
	splitSwap            = false
	dropDeleteMarks      = false
	level0AsLevel        = false
	level0First          = false
	moveIgnoresOverlap   = false
	noGapCut             = false
	dropMergeMarks       = false
	loseItem             = false
	marksBeforeDeletions = false
	keepPositions        = false
	rewriteAsLevel       = false
	noReadCheck          = false
	keepDeletedSlices    = false
	walkIgnoresRanges    = false
	mergeKeepsOlder      = false
	liveFromOldest       = false
	noValueTimes         = false
	noValueRow           = false
	noFileOverhead       = false
	thresholdWithoutBase = false
)
