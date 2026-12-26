//go:build osmiatest

package engine

import (
	"sync/atomic"
	"testing"
)

// setHook stores fn, which is not nil, in h until the end of the test t.
func setHook[F any](t testing.TB, h *atomic.Pointer[F], fn F) {
	h.Store(&fn)
	t.Cleanup(func() { h.Store(nil) })
}

// withAtomicDefect turns on the deliberate defect at on for the rest of the
// test t.
func withAtomicDefect(t testing.TB, on *atomic.Bool) {
	on.Store(true)
	t.Cleanup(func() { on.Store(false) })
}

// SetDropDeleteMarks turns on or off the deliberate defect that makes the
// flush drop every delete mark.
func SetDropDeleteMarks(on bool) { dropDeleteMarks = on }

// MergeCounts are the counts and the sizes of one merge or push-down.
type MergeCounts struct {
	Kind                             string
	From, To                         int
	ReadFrom, ReadTo, Moved, Written uint64
	MovedFiles, NewFiles             int
	LargestTo, BaseTarget            uint64
	ItemsRead, ItemsWritten          uint64
	Shadowed, MarksDropped           uint64
	CutSize, CutOverlap, CutGap      int
}

// SetOnStep sets the function that gets the counts of each merge and
// push-down until the end of the test t, or none when fn is nil.
func SetOnStep(t testing.TB, fn func(MergeCounts)) {
	if fn == nil {
		onStep.Store(nil)
		return
	}
	setHook(t, &onStep, func(s mergeStats) {
		fn(MergeCounts{
			Kind: s.kind.String(), From: s.from, To: s.to,
			ReadFrom: s.readFrom, ReadTo: s.readTo, Moved: s.moved, Written: s.written,
			MovedFiles: s.movedFiles, NewFiles: s.newFiles,
			LargestTo: s.largestTo, BaseTarget: s.baseTarget,
			ItemsRead: s.itemsRead, ItemsWritten: s.itemsWritten,
			Shadowed: s.shadowed, MarksDropped: s.marksDropped,
			CutSize: s.cuts[cutSize], CutOverlap: s.cuts[cutOverlap], CutGap: s.cuts[cutGap],
		})
	})
}

// SetMoveIgnoresOverlap turns on or off the deliberate defect that moves a
// data file whatever it overlaps in the level after the destination.
func SetMoveIgnoresOverlap(on bool) { moveIgnoresOverlap = on }

// SetDropMergeMarks turns on or off the deliberate defect that makes a merge
// drop each delete mark.
func SetDropMergeMarks(on bool) { dropMergeMarks = on }

// SetLevel0AsLevel turns on or off the deliberate defect that takes the
// places older than a run of level 0 for those of a level.
func SetLevel0AsLevel(on bool) { level0AsLevel = on }

// RewriteCounts are the counts of one rewrite.
type RewriteCounts struct {
	// Row is the row of the order of the steps that chose the rewrite, and
	// Level the level of the data file.
	Row                                                  Row
	Level                                                int
	Read, Written                                        uint64
	NewFiles                                             int
	ItemsRead, ItemsWritten, MarksDropped, ItemsShadowed uint64
	CutSize, CutOverlap, CutGap                          int
}

// SetOnRewrite sets the function that gets the counts of each rewrite until
// the end of the test t, or none when fn is nil.
func SetOnRewrite(t testing.TB, fn func(RewriteCounts)) {
	if fn == nil {
		onRewrite.Store(nil)
		return
	}
	setHook(t, &onRewrite, func(s rewriteStats) {
		fn(RewriteCounts{
			Row: s.row, Level: s.at.level,
			Read: s.read, Written: s.written, NewFiles: s.newFiles,
			ItemsRead: s.itemsRead, ItemsWritten: s.itemsWritten, MarksDropped: s.marksDropped, ItemsShadowed: s.itemsShadowed,
			CutSize: s.cuts[cutSize], CutOverlap: s.cuts[cutOverlap], CutGap: s.cuts[cutGap],
		})
	})
}

// SetRewriteAsLevel turns on or off the deliberate defect that takes the
// places older than a run of level 0, for its rewrite, for those of a level.
func SetRewriteAsLevel(on bool) { rewriteAsLevel = on }

// SetKeepPositions turns on or off the deliberate defect that makes the
// flush keep a merge position that its range deletions hold.
func SetKeepPositions(on bool) { keepPositions = on }

// SetKeepDeletedSlices turns on or off the deliberate defect that makes the
// flush apply no range deletion to the slices.
func SetKeepDeletedSlices(on bool) { keepDeletedSlices = on }

// SetWalkIgnoresRanges turns on or off the deliberate defect that makes a
// walk give the keys that a range deletion of a newer memtable holds.
func SetWalkIgnoresRanges(on bool) { walkIgnoresRanges = on }

// ValueCounts are the counts of one rewrite of a value file.
type ValueCounts struct {
	// Row is the row of the order of the steps that chose the rewrite, and
	// Outcome what it did: "removed", "kept", "dissolved", or "copied".
	Row     Row
	Outcome string
	// Checked and Live are the numbers of the values that it checked and
	// that were live, and LiveBytes the bytes of the live ones.
	Checked, Live int
	LiveBytes     uint64
	Read, Written uint64
}

// SetOnValue sets the function that gets the counts of each rewrite of a
// value file until the end of the test t, or none when fn is nil.
func SetOnValue(t testing.TB, fn func(ValueCounts)) {
	if fn == nil {
		onValue.Store(nil)
		return
	}
	setHook(t, &onValue, func(s valueStats) {
		fn(ValueCounts{
			Row: s.row, Outcome: s.outcome.String(),
			Checked: s.checked, Live: s.live, LiveBytes: s.liveBytes,
			Read: s.read, Written: s.written,
		})
	})
}

// SetOnSplit sets the function that gets the number of the new value files
// of each merge and push-down until the end of the test t, or none when fn
// is nil.
func SetOnSplit(t testing.TB, fn func(newValueFiles int)) {
	if fn == nil {
		onStep.Store(nil)
		return
	}
	setHook(t, &onStep, func(s mergeStats) { fn(s.newValueFiles) })
}

// SetMergeKeepsOlder turns on or off the deliberate defect that makes a
// merge keep the item of the oldest source of a key.
func SetMergeKeepsOlder(on bool) { mergeKeepsOlder = on }

// SetNoReadCheck turns on or off the check of the reads after each step that
// is not a flush.
func SetNoReadCheck(on bool) { noReadCheck = on }
