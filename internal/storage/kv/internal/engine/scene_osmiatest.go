//go:build osmiatest

package engine

import (
	"slices"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The scenes of the storage engine that the test-only build counts.
const (
	// sceneMergeWithOlderSnapshot is a merge or a rewrite that takes a data
	// file that a range deletion narrowed, while a snapshot holds a state
	// in which the file has other slices: a state before that range
	// deletion.
	sceneMergeWithOlderSnapshot = "deleted_range_merge_with_older_snapshot"
	// sceneReadAfterFailure is a read of a snapshot that started before the
	// engine broke, and returns after the break.
	sceneReadAfterFailure = "read_returned_after_failure"
)

func oldVersionRewritten() { testport.Scene(testport.KVOldVersionRewritten) }

// stepHook, when it holds a function, gets the kind of each step before the
// step runs, and StepNone after it, on the goroutine of the step.
var stepHook atomic.Pointer[func(StepKind)]

// SetStepHook sets the function that gets the kind of each step of every
// engine of the process before the step runs, and StepNone after it, on the
// goroutine of the step. A nil fn removes it. Only the test-only build has
// it.
func SetStepHook(fn func(StepKind)) {
	if fn == nil {
		stepHook.Store(nil)
		return
	}
	stepHook.Store(&fn)
}

// stepRuns gives k to the hook of the steps.
func stepRuns(k StepKind) {
	if fn := stepHook.Load(); fn != nil {
		(*fn)(k)
	}
}

// breakHook, when it holds a function, gets the first error of each break
// of an engine.
var breakHook atomic.Pointer[func(error)]

// SetBreakHook sets the function that gets the first error of each break of
// an engine of the process, on the goroutine that breaks it, after the
// break: no operation of that engine changes the disk after the function
// starts. The goroutine can hold a lock of the engine, so the function must
// not call the engine. A nil fn removes it. Only the test-only build has it.
func SetBreakHook(fn func(err error)) {
	if fn == nil {
		breakHook.Store(nil)
		return
	}
	breakHook.Store(&fn)
}

// breakRuns gives err, the first error of a break, to the hook of the
// breaks.
func breakRuns(err error) {
	if fn := breakHook.Load(); fn != nil {
		(*fn)(err)
	}
}

// countStepScenes counts the scene of a merge or a rewrite of a data file
// that a range deletion narrowed while a snapshot of an older state is open:
// the step st on the state cur takes a data file that has the time of a
// range deletion or more than one slice, and a state that a hold keeps has
// other slices of that file.
func (e *Engine) countStepScenes(cur *manifest.State, st step) {
	var inputs []base.FileName
	switch st.kind {
	case StepMergeLevel0, StepPushDown:
		var p *mergePlan
		if st.kind == StepMergeLevel0 {
			p = e.planLevel0(cur, targetsOf(cur, &e.fixed).base)
		} else {
			p = e.planPushDown(cur, st.level, st.chosenFile())
		}
		if p == nil {
			return
		}
		for i := range p.sources {
			for _, x := range p.sources[i].inputs {
				if !x.moved {
					inputs = append(inputs, x.file.Name)
				}
			}
		}
	case StepRewrite:
		inputs = []base.FileName{st.file}
	case StepNone, StepFlush, StepRewriteValue:
		return
	}
	held := e.dir.HeldStates()
	for _, name := range inputs {
		now := slicesOf(cur, name)
		if len(now) < 2 && !narrowedAt(cur, name) {
			continue
		}
		for _, s := range held {
			if was := slicesOf(s, name); s != cur && len(was) > 0 && !slices.EqualFunc(was, now, func(a, b base.Range) bool { return a.Covers(b) && b.Covers(a) }) {
				testport.Scene(sceneMergeWithOlderSnapshot)
				return
			}
		}
	}
}

// slicesOf returns the ranges of the slices of the data file name in s.
func slicesOf(s *manifest.State, name base.FileName) []base.Range {
	var out []base.Range
	for level := range manifest.NumLevels {
		for _, r := range s.Runs(level) {
			for _, sl := range r.Slices() {
				if sl.File == name {
					out = append(out, sl.Range)
				}
			}
		}
	}
	return out
}

// narrowedAt reports whether the data file name has the time of a range
// deletion in s.
func narrowedAt(s *manifest.State, name base.FileName) bool {
	if _, r, ok := findFile(s, name); ok {
		if f, ok := r.File(name); ok {
			return !f.RangeDeleted.IsZero()
		}
	}
	return false
}

// readStarts returns whether the engine is not broken at the start of a
// read, for readEnds.
func (e *Engine) readStarts() bool { return e.fs.Err() == nil }

// readEnds counts the scene of a read that started before the engine broke
// and returns after the break. clean is what readStarts returned.
func (e *Engine) readEnds(clean bool) {
	if clean && e.fs.Err() != nil {
		testport.Scene(sceneReadAfterFailure)
	}
}
