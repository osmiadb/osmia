//go:build !osmiatest

package engine

// moveHook does nothing in the release build. In the test-only build, it
// runs the hook of a test at a point of the move of a pinned memtable.
func moveHook(movePoint) {}

// The release build has no deliberate defect of the move. The test-only
// build has atomic variables in their place.
var (
	splitMove never
	noMove    never
)

// never is a deliberate defect that the release build does not have.
type never struct{}

// Load reports false.
func (never) Load() bool { return false }
