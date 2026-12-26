//go:build osmiatest

package commithistory

import "github.com/osmiadb/osmia/internal/format/logentry"

// PendingCount returns the number of undrained records across pending segments.
func (c *CommitHistory) PendingCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	total := 0
	for i := range c.pending {
		total += c.pending[i].liveCount()
	}
	return total
}

// LimitedLSNs returns the current limited LSN bounds for conflict, watchOnly,
// and backfill.
func (c *CommitHistory) LimitedLSNs() (conflict, watchOnly, backfill logentry.LSN) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conflict.limited, c.watchOnly.limited, c.backfill.limited
}
