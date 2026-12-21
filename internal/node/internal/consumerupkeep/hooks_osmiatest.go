//go:build osmiatest

package consumerupkeep

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// faultHooks holds test-only hooks on Runner in osmiatest builds.
type faultHooks struct {
	beforeCommit atomic.Pointer[func(ids.ShardID, *commitrequest.Request)]
	afterDeliver atomic.Pointer[func(ids.ShardID, commitrequest.Answer)]
}

func (h *faultHooks) beforeCommitHook(shardID ids.ShardID) func(*commitrequest.Request) {
	return func(req *commitrequest.Request) {
		if fn := h.beforeCommit.Load(); fn != nil {
			(*fn)(shardID, req)
		}
	}
}

func (h *faultHooks) onAfterDeliver(shardID ids.ShardID, ans commitrequest.Answer) {
	if fn := h.afterDeliver.Load(); fn != nil {
		(*fn)(shardID, ans)
	}
}

// SetBeforeCommitHook installs or clears a hook invoked before each consumer
// commit attempt.
func (r *Runner) SetBeforeCommitHook(fn func(ids.ShardID, *commitrequest.Request)) {
	if fn == nil {
		r.hooks.beforeCommit.Store(nil)
		return
	}
	r.hooks.beforeCommit.Store(&fn)
}

// SetAfterDeliverHook installs or clears a hook invoked after each
// ConsumerDeliver commit completes.
func (r *Runner) SetAfterDeliverHook(fn func(ids.ShardID, commitrequest.Answer)) {
	if fn == nil {
		r.hooks.afterDeliver.Store(nil)
		return
	}
	r.hooks.afterDeliver.Store(&fn)
}
