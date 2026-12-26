//go:build osmiatest

package engine

// CheckRoom returns a consistent (used, limit, ok) observation evaluated
// against the same limit reading under memPool.mu. Only the test-only build
// has it.
func (p *Pool) CheckRoom(waiting int64) (used, limit int64, ok bool) {
	return p.mem.checkRoom(waiting)
}
