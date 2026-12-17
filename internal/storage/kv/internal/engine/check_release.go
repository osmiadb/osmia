//go:build !osmiatest

package engine

import "github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"

// checkStep does nothing in the release build. In the test-only build, it
// checks that a step that is not a flush changes no read.
func (e *Engine) checkStep(_, _ *manifest.State) error { return nil }

// checkRuns does nothing in the release build. In the test-only build, it
// checks the rules of the runs after each step.
func (e *Engine) checkRuns(bool) error { return nil }

// checkRefs does nothing in the release build. In the test-only build, it
// checks after each step that each first value reference names a value that
// the state holds.
func (e *Engine) checkRefs() error { return nil }

// checkNames does nothing in the release build. In the test-only build, it
// checks the names in the directory of the engine after the open and after
// each step.
func (e *Engine) checkNames(bool) error { return nil }
