//go:build !osmiatest

package engine

import "github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"

// stepRuns does nothing in the release build. In the test-only build, it
// gives the kind of a step to the hook of a test.
func stepRuns(StepKind) {}

// breakRuns does nothing in the release build. In the test-only build, it
// gives the first error of a break to the hook of a test.
func breakRuns(error) {}

// countStepScenes does nothing in the release build. In the test-only build,
// it counts the scene of a merge of a narrowed data file while a snapshot of
// an older state is open.
func (e *Engine) countStepScenes(*manifest.State, step) {}

// readStarts returns false in the release build. In the test-only build, it
// returns whether the engine is not broken at the start of a read.
func (e *Engine) readStarts() bool { return false }

// readEnds does nothing in the release build. In the test-only build, it
// counts the scene of a read that returns after a break.
func (e *Engine) readEnds(bool) {}

func oldVersionRewritten() {}
