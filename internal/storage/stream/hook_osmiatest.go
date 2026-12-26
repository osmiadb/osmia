//go:build osmiatest

package stream

import "sync/atomic"

// breakHook, when it holds a function, gets the first error of each break of
// a Store.
var breakHook atomic.Pointer[func(error)]

// SetBreakHook sets the function that gets the first error of each break of a
// Store of the process, on the goroutine that breaks it, after the break: no
// operation of that Store changes the disk after the function starts. The
// goroutine can hold a lock of the Store, so the function must not call the
// Store. A nil fn removes it. Only the test-only build has it.
func SetBreakHook(fn func(err error)) {
	if fn == nil {
		breakHook.Store(nil)
		return
	}
	breakHook.Store(&fn)
}

// breakRuns gives err, the first error of a break, to the hook of the breaks.
func breakRuns(err error) {
	if fn := breakHook.Load(); fn != nil {
		(*fn)(err)
	}
}

// stepHook, when it holds a function, gets the path of the temporary file of
// each background step of a Store and the kind of the step before the file is
// created.
var stepHook atomic.Pointer[func(path, kind string)]

// SetStepHook sets the function that gets the path of the temporary file of
// each step of a Store of the process, with the kind of the step, right before
// the file is created. A nil fn removes it. Only the test-only build has it.
func SetStepHook(fn func(path, kind string)) {
	if fn == nil {
		stepHook.Store(nil)
		return
	}
	stepHook.Store(&fn)
}

// stepStarts gives path and kind to the hook of the steps.
func stepStarts(path, kind string) {
	if fn := stepHook.Load(); fn != nil {
		(*fn)(path, kind)
	}
}

var stampBeforeDrainHook atomic.Pointer[func([]SegStamp)]

// SetStampBeforeDrainHook installs a test-only hook invoked after Store.mu is
// released and before queued erasure stamps are drained to OnSegmentDeleted.
// A nil fn removes it. Only the test-only build has it.
func SetStampBeforeDrainHook(fn func([]SegStamp)) {
	if fn == nil {
		stampBeforeDrainHook.Store(nil)
		return
	}
	stampBeforeDrainHook.Store(&fn)
}

func stampBeforeDrain(stamps []SegStamp) {
	if fn := stampBeforeDrainHook.Load(); fn != nil {
		(*fn)(stamps)
	}
}

var appendGapHook atomic.Pointer[func()]

// SetAppendGapHook installs a test-only hook that Append runs between its
// check of the metadata and the write, while it holds neither mu nor an IO
// permit. A nil fn removes it. Only the test-only build has it.
func SetAppendGapHook(fn func()) {
	if fn == nil {
		appendGapHook.Store(nil)
		return
	}
	appendGapHook.Store(&fn)
}

func appendGapStarts() {
	if fn := appendGapHook.Load(); fn != nil {
		(*fn)()
	}
}

var drainHook atomic.Pointer[func()]

// SetDrainHook installs a test-only hook that runs after a failure is latched
// and before the gate drains for it, while the goroutine holds neither mu nor
// an IO permit. A nil fn removes it. Only the test-only build has it.
func SetDrainHook(fn func()) {
	if fn == nil {
		drainHook.Store(nil)
		return
	}
	drainHook.Store(&fn)
}

func drainStarts() {
	if fn := drainHook.Load(); fn != nil {
		(*fn)()
	}
}
