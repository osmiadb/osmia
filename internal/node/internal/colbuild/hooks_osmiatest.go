//go:build osmiatest

package colbuild

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// faultHooks holds test-only hooks on Runner in osmiatest builds.
type faultHooks struct {
	afterBuild atomic.Pointer[func(ids.ShardID)]
	beforeView atomic.Pointer[func(ids.ShardID)]
}

func (h *faultHooks) onAfterBuild(id ids.ShardID) {
	if fn := h.afterBuild.Load(); fn != nil {
		(*fn)(id)
	}
}

func (h *faultHooks) onBeforeView(id ids.ShardID) {
	if fn := h.beforeView.Load(); fn != nil {
		(*fn)(id)
	}
}

// SetAfterBuildHook installs or clears a hook invoked right after a build
// finishes and before InstallProjection acquires the apply lock.
func (r *Runner) SetAfterBuildHook(fn func(ids.ShardID)) {
	if fn == nil {
		r.hooks.afterBuild.Store(nil)
		return
	}
	r.hooks.afterBuild.Store(&fn)
}

// SetBeforeViewHook installs or clears a hook invoked after choosing work and
// before opening the build View.
func (r *Runner) SetBeforeViewHook(fn func(ids.ShardID)) {
	if fn == nil {
		r.hooks.beforeView.Store(nil)
		return
	}
	r.hooks.beforeView.Store(&fn)
}
