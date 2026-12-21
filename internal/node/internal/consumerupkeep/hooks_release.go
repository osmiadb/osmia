//go:build !osmiatest

package consumerupkeep

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// faultHooks carries no state in release builds.
type faultHooks struct{}

func (h *faultHooks) beforeCommitHook(ids.ShardID) func(*commitrequest.Request) { return nil }
func (h *faultHooks) onAfterDeliver(ids.ShardID, commitrequest.Answer)          {}
