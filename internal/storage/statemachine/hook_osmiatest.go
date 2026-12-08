//go:build osmiatest

package statemachine

import "sync/atomic"

// commitHook, when non-nil, receives each CommitStage reached by any Machine
// or Views in the process.
var commitHook atomic.Pointer[func(CommitStage)]

// SetCommitHook sets the function invoked at deterministic CommitStage points
// during Apply, CommitColumnarStep, and stream reclamation. A nil fn clears
// it. Only the test-only build provides this hook.
func SetCommitHook(fn func(CommitStage)) {
	if fn == nil {
		commitHook.Store(nil)
		return
	}
	commitHook.Store(&fn)
}

// commitStage notifies the registered commit hook, if any.
func commitStage(stage CommitStage) {
	if fn := commitHook.Load(); fn != nil {
		(*fn)(stage)
	}
}
