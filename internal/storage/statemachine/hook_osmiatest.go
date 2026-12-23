//go:build osmiatest

package statemachine

import "sync/atomic"

// commitHook, when non-nil, receives each CommitStage reached by any Machine
// or Views in the process.
var commitHook atomic.Pointer[func(CommitStage)]

// SetCommitHook sets the function invoked at deterministic CommitStage points
// during Apply and stream reclamation. A nil fn clears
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

var snapshotCRCHook atomic.Pointer[func()]

func setSnapshotCRCFileHook(fn func()) {
	if fn == nil {
		snapshotCRCHook.Store(nil)
		return
	}
	snapshotCRCHook.Store(&fn)
}

func snapshotCRCFileHook() {
	if fn := snapshotCRCHook.Load(); fn != nil {
		(*fn)()
	}
}

var holdDeliverHookFn atomic.Pointer[func()]

func setHoldDeliverHook(fn func()) {
	if fn == nil {
		holdDeliverHookFn.Store(nil)
		return
	}
	holdDeliverHookFn.Store(&fn)
}

func holdDeliverHook() {
	if fn := holdDeliverHookFn.Load(); fn != nil {
		(*fn)()
	}
}
