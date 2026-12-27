//go:build osmiatest

package engine

import "sync/atomic"

// onSwap, when it holds a function, runs at each point of the switch of a
// flush. A test sets it to make a snapshot at a chosen point.
var onSwap atomic.Pointer[func(swapPoint)]

// hook runs onSwap at the point p.
func hook(p swapPoint) { runHook(&onSwap, p) }

// onBeforeBounds, when it holds a function, runs inside summarizeState before
// acquiring versionState.mu.
var onBeforeBounds atomic.Pointer[func()]

// beforeBounds runs onBeforeBounds.
func beforeBounds() {
	if fn := onBeforeBounds.Load(); fn != nil {
		(*fn)()
	}
}

// onWoken, when it holds a function, runs in wait after the wait ends,
// before wait takes the lock again. A test sets it to choose what changes
// before the waiting call looks at the engine again.
var onWoken atomic.Pointer[func()]

// woken runs onWoken.
func woken() {
	if fn := onWoken.Load(); fn != nil {
		(*fn)()
	}
}

// onStep, when it holds a function, gets the counts of each merge and
// push-down that ends with no failure.
var onStep atomic.Pointer[func(mergeStats)]

// stepDone gives the counts of a merge or a push-down to onStep.
func stepDone(s mergeStats) { runHook(&onStep, s) }

// onRewrite, when it holds a function, gets the counts of each rewrite that
// ends with no failure.
var onRewrite atomic.Pointer[func(rewriteStats)]

// rewriteDone gives the counts of a rewrite to onRewrite.
func rewriteDone(s rewriteStats) { runHook(&onRewrite, s) }

// onValue, when it holds a function, gets the counts of each rewrite of a
// value file that ends with no failure.
var onValue atomic.Pointer[func(valueStats)]

// valueDone gives the counts of a rewrite of a value file to onValue.
func valueDone(s valueStats) { runHook(&onValue, s) }

// onLiveScanned, when it holds a function, runs after the rewrite of a value
// file checked the liveness of its values, before it takes the lock of the
// steps again. A test sets it to run a step while the rewrite waits.
var onLiveScanned atomic.Pointer[func()]

// liveScanned runs onLiveScanned.
func liveScanned() {
	if fn := onLiveScanned.Load(); fn != nil {
		(*fn)()
	}
}

// runHook gives v to the function that h holds, if any. The hooks are
// atomic, so a test can set or clear one while an engine of another test
// still runs its background work.
func runHook[T any](h *atomic.Pointer[func(T)], v T) {
	if fn := h.Load(); fn != nil {
		(*fn)(v)
	}
}

// The deliberate defects of the tests. Each one breaks one rule, so that a
// test shows that its check finds the break. Only the test-only build has
// them.
var (
	// splitSwap makes the switch of a flush two changes: it drops the
	// flushed memtable first, and switches the state in a second change.
	splitSwap bool
	// dropDeleteMarks makes the flush drop every delete mark, also when an
	// older slice holds its key.
	dropDeleteMarks bool
	// level0AsLevel makes the places older than a run of level 0 the levels
	// 1 to 6 only, as for a level, with no older run of level 0.
	level0AsLevel bool
	// level0First puts RowMergeLevel0 before RowPushDown in the order of the
	// steps.
	level0First bool
	// moveIgnoresOverlap moves a data file whatever it overlaps in the level
	// after the destination.
	moveIgnoresOverlap bool
	// noGapCut makes a merge write a new file across a slice of the
	// destination that is not a new file.
	noGapCut bool
	// dropMergeMarks makes a merge drop every delete mark, and count it as
	// dropped.
	dropMergeMarks bool
	// loseItem makes a merge or a rewrite leave out one item that it
	// neither writes nor counts as dropped.
	loseItem bool
	// marksBeforeDeletions makes the flush judge its delete marks by the
	// slices before it applies its range deletions to them.
	marksBeforeDeletions bool
	// keepPositions makes the flush keep a merge position that its range
	// deletions hold.
	keepPositions bool
	// rewriteAsLevel makes the places older than a run of level 0, for its
	// rewrite, the levels 1 to 6 only, as for a level, with no older run of
	// level 0.
	rewriteAsLevel bool
	// noReadCheck turns off the check of the reads after each step that is
	// not a flush, so that a test sees what a read after the step finds.
	noReadCheck bool
	// keepDeletedSlices makes the flush apply no range deletion to the
	// slices.
	keepDeletedSlices bool
	// walkIgnoresRanges makes a walk give the keys of an older source that
	// a range deletion of a newer memtable holds.
	walkIgnoresRanges bool
	// mergeKeepsOlder makes a merge keep the item of the oldest source of a
	// key, so that an older item comes above a newer one.
	mergeKeepsOlder bool
	// liveFromOldest makes the rewrite of a value file take the item of a
	// key in the oldest place that holds it, in place of the first item.
	liveFromOldest bool
	// noRefCheck turns off the check of the value references after each
	// step, so that a test sees what a read after the step finds.
	noRefCheck bool
	// noValueTimes makes the flush record no time on a value file whose
	// keys its range deletions hold in part.
	noValueTimes bool
	// noValueRow takes RowValueBacklog and RowValue out of the order of the steps.
	noValueRow bool
	// noFileOverhead makes the bound of the bytes of a step leave out the
	// fixed amount of each new file.
	noFileOverhead bool
	// thresholdWithoutBase makes StepBytesMax leave out the data files of
	// the base level from the bound of a merge of level 0.
	thresholdWithoutBase bool
)
