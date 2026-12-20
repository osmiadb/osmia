//go:build !osmiatest

package node

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// faultHooks carries no state in release builds.
type faultHooks struct{}

func (h *faultHooks) onAfterApply(logentry.LSN)                               {}
func (h *faultHooks) onBeforeApply(*shardUnit, logentry.LSN)                  {}
func (h *faultHooks) onBeforeDetachInvalid(*shardUnit, logentry.LSN)          {}
func (h *faultHooks) onBeforeTerm(*shardUnit)                                 {}
func (h *faultHooks) onAfterBuild(*shardUnit)                                 {}
func (h *faultHooks) onBeforeView(*shardUnit)                                 {}
func (h *faultHooks) onAfterConsumerDeliver(*shardUnit, commitrequest.Answer) {}
func (h *faultHooks) outboxDropHook(*shardUnit) func(*commitrequest.Request) {
	return nil
}
func (h *faultHooks) consumerCommitHook(*shardUnit) func(*commitrequest.Request) {
	return nil
}

// refFaultHooks carries no state in release builds.
type refFaultHooks struct{}

func (h *refFaultHooks) onBeforePublish(refRoot) {}
