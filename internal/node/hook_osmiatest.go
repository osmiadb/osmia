//go:build osmiatest

package node

import "github.com/osmiadb/osmia/internal/format/logentry"

// SetAfterApply sets the function that n calls after a shard of n applied an
// entry, with the LSN of the entry. It runs on the goroutine of the apply,
// with no lock of the shard held, before the checkpoint by the amount of the
// log, and the shard has not caught up with the entry until it returns. A
// nil fn removes it. Only the test-only build has it.
func (n *Node) SetAfterApply(fn func(logentry.LSN)) {
	if fn == nil {
		n.afterApply.Store(nil)
		return
	}
	n.afterApply.Store(&fn)
}
