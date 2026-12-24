//go:build osmiatest

package refkv

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// faultHooks holds test-only hooks on Store in osmiatest builds.
type faultHooks struct {
	beforePublish    atomic.Pointer[func(Root)]
	beforeHistoryAdd atomic.Pointer[func(logentry.LSN)]
}

func (h *faultHooks) onBeforePublish(root Root) {
	if fn := h.beforePublish.Load(); fn != nil {
		(*fn)(root)
	}
}

func (h *faultHooks) onBeforeHistoryAdd(lsn logentry.LSN) {
	if fn := h.beforeHistoryAdd.Load(); fn != nil {
		(*fn)(lsn)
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

// SetBeforeHistoryAddHook installs or clears a hook invoked right before Store
// records an applied entry's write ranges into its history.
func (s *Store) SetBeforeHistoryAddHook(fn func(logentry.LSN)) {
	if fn == nil {
		s.hooks.beforeHistoryAdd.Store(nil)
		return
	}
	s.hooks.beforeHistoryAdd.Store(&fn)
}
