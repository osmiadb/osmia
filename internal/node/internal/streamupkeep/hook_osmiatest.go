//go:build osmiatest

package streamupkeep

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
)

var scatteredCommitHook atomic.Pointer[func(ids.ShardID, *commitrequest.Request)]

// SetScatteredCommitHook installs a test-only hook invoked right before
// retireScattered sends its OCC commit request. Passing nil clears it.
func SetScatteredCommitHook(fn func(ids.ShardID, *commitrequest.Request)) {
	if fn == nil {
		scatteredCommitHook.Store(nil)
		return
	}
	scatteredCommitHook.Store(&fn)
}

func scatteredBeforeCommit(shardID ids.ShardID) func(*commitrequest.Request) {
	return func(req *commitrequest.Request) {
		if fn := scatteredCommitHook.Load(); fn != nil {
			(*fn)(shardID, req)
		}
	}
}
