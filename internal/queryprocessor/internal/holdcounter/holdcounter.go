// Package holdcounter owns the batch_hold and batch_hold_all disk fault
// pause points and the atomic flag coordinating single-batch holds across
// shards that share a flag.
//
// # Invariants
//
//   - Counter always holds a non-nil *atomic.Bool after New returns; when the
//     caller passes nil, Counter points to its own private atomic.Bool.
//   - Wait stalls at most one caller at a time on batch_hold among all
//     Counters sharing the same flag, and always clears the flag before
//     returning.
package holdcounter

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// faultBatchHold holds one batch between its reads and conflict check so
	// another batch can commit in between.
	faultBatchHold = "batch_hold"
	// faultBatchHoldAll holds every batch at the same point so many batches
	// are in progress at once.
	faultBatchHoldAll = "batch_hold_all"
)

// Counter coordinates batch_hold stalling using either a shared flag or its
// own private flag.
type Counter struct {
	flag *atomic.Bool
	own  atomic.Bool
}

// New returns a Counter backed by shared when non-nil, or by its own private
// atomic.Bool when shared is nil.
func New(shared *atomic.Bool) *Counter {
	c := &Counter{flag: shared}
	if c.flag == nil {
		c.flag = &c.own
	}
	return c
}

// Wait stalls while batch_hold_all is enabled. It also stalls while
// batch_hold is enabled when no other batch holds the shared flag, allowing
// other batches to proceed while one waits.
func (c *Counter) Wait() {
	if !testport.Enabled {
		return
	}
	testport.Stall(testport.Disk, faultBatchHoldAll)
	if !testport.Fault(testport.Disk, faultBatchHold) || !c.flag.CompareAndSwap(false, true) {
		return
	}
	defer c.flag.Store(false)
	testport.Stall(testport.Disk, faultBatchHold)
}
