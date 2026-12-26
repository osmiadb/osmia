//go:build osmiatest

package commithistory

// PendingCount returns the number of queued entries in the pending lane.
func (c *CommitHistory) PendingCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.pending.count
}
