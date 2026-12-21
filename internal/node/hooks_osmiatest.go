//go:build osmiatest

package node

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// faultHooks holds test-only hooks in osmiatest builds.
type faultHooks struct {
	afterApply           atomic.Pointer[func(logentry.LSN)]
	beforeApply          atomic.Pointer[func(*shardUnit, logentry.LSN)]
	beforeDetachInvalid  atomic.Pointer[func(*shardUnit, logentry.LSN)]
	beforeTerm           atomic.Pointer[func(*shardUnit)]
	beforeOutboxDrop     atomic.Pointer[func(*shardUnit, *commitrequest.Request)]
	beforeConsumerCommit atomic.Pointer[func(*shardUnit, *commitrequest.Request)]
	afterConsumerDeliver atomic.Pointer[func(*shardUnit, commitrequest.Answer)]
}

func (h *faultHooks) onAfterApply(lsn logentry.LSN) {
	if fn := h.afterApply.Load(); fn != nil {
		(*fn)(lsn)
	}
}

func (h *faultHooks) onBeforeApply(sh *shardUnit, lsn logentry.LSN) {
	if fn := h.beforeApply.Load(); fn != nil {
		(*fn)(sh, lsn)
	}
}

func (h *faultHooks) onBeforeDetachInvalid(sh *shardUnit, lsn logentry.LSN) {
	if fn := h.beforeDetachInvalid.Load(); fn != nil {
		(*fn)(sh, lsn)
	}
}

func (h *faultHooks) onBeforeTerm(sh *shardUnit) {
	if fn := h.beforeTerm.Load(); fn != nil {
		(*fn)(sh)
	}
}

func (h *faultHooks) onAfterConsumerDeliver(sh *shardUnit, ans commitrequest.Answer) {
	if fn := h.afterConsumerDeliver.Load(); fn != nil {
		(*fn)(sh, ans)
	}
}

func (h *faultHooks) outboxDropHook(sh *shardUnit) func(*commitrequest.Request) {
	return requestHook(&h.beforeOutboxDrop, sh)
}

func (h *faultHooks) consumerCommitHook(sh *shardUnit) func(*commitrequest.Request) {
	return requestHook(&h.beforeConsumerCommit, sh)
}

// requestHook returns the BeforeCommit of a shardcommit.Committer on the shard
// sh that runs the hook that a test stored in p, when there is one.
func requestHook(p *atomic.Pointer[func(*shardUnit, *commitrequest.Request)], sh *shardUnit) func(*commitrequest.Request) {
	return func(req *commitrequest.Request) {
		if fn := p.Load(); fn != nil {
			(*fn)(sh, req)
		}
	}
}
