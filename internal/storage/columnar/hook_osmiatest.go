//go:build osmiatest

package columnar

import "sync/atomic"

// writerHook, when it holds a function, gets the path of the file of each
// new part, and the kind of the step that writes it.
var writerHook atomic.Pointer[func(path, kind string)]

// SetWriterHook sets the function that gets the path of the file of each
// part that a Store of the process starts to write, with the name of the
// kind of its step in StepKindNames, before the first write to the file, on
// the goroutine that writes it. A nil fn removes it. Only the test-only build
// has it.
func SetWriterHook(fn func(path, kind string)) {
	if fn == nil {
		writerHook.Store(nil)
		return
	}
	writerHook.Store(&fn)
}

// writerStarts gives the path of a new file of a part and the kind of its
// step to the hook of the writers.
func writerStarts(path, kind string) {
	if fn := writerHook.Load(); fn != nil {
		(*fn)(path, kind)
	}
}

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
