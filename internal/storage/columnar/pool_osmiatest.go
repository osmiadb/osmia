//go:build osmiatest

package columnar

// SetMemoryLimit sets the memory of the MemParts of the node at which the
// new appends wait, in the test-only build, so that a test of the node
// reaches the limit with a few rows.
func (p *Pool) SetMemoryLimit(n int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.memLimit = n
	close(p.room)
	p.room = make(chan struct{})
}
