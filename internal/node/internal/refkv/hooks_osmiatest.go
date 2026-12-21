//go:build osmiatest

package refkv

import "sync/atomic"

// faultHooks holds test-only hooks on Store in osmiatest builds.
type faultHooks struct {
	beforePublish atomic.Pointer[func(Root)]
}

func (h *faultHooks) onBeforePublish(root Root) {
	if fn := h.beforePublish.Load(); fn != nil {
		(*fn)(root)
	}
}

// SetBeforePublishHook installs or clears a hook invoked right before Store
// publishes a new Root.
func (s *Store) SetBeforePublishHook(fn func(Root)) {
	if fn == nil {
		s.hooks.beforePublish.Store(nil)
		return
	}
	s.hooks.beforePublish.Store(&fn)
}
