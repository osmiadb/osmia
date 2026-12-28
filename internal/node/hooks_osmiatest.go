//go:build osmiatest

package node

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// faultHooks holds test-only hooks in osmiatest builds.
type faultHooks struct {
	afterApply          atomic.Pointer[func(logentry.LSN)]
	beforeApply         atomic.Pointer[func(*shardUnit, logentry.LSN)]
	beforeDetachInvalid atomic.Pointer[func(*shardUnit, logentry.LSN)]
	beforeTerm          atomic.Pointer[func(*shardUnit)]
	beforeOutboxDrop    atomic.Pointer[func(*shardUnit, *commitrequest.Request)]
	takeoverStep        atomic.Pointer[func(takeoverStep) error]
}

// onTakeoverStep returns the error with which a test stops the first start
// after a takeover at step.
func (h *faultHooks) onTakeoverStep(step takeoverStep) error {
	if fn := h.takeoverStep.Load(); fn != nil {
		return (*fn)(step)
	}
	return nil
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

func (h *faultHooks) outboxDropHook(sh *shardUnit) func(*commitrequest.Request) {
	return requestHook(&h.beforeOutboxDrop, sh)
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
