//go:build osmiatest

package engine

import "sync/atomic"

// onMove, when it holds a function, runs at each point of the move of a
// pinned memtable. A test sets it to read or to close a snapshot at a chosen
// point.
var onMove atomic.Pointer[func(movePoint)]

// moveHook runs onMove at the point p.
func moveHook(p movePoint) { runHook(&onMove, p) }

// The deliberate defects of the tests of the move. Only the test-only build
// has them. The move runs in the background, so they are atomic.
var (
	// splitMove makes the change of the form of a moved memtable two
	// changes: the reads first read a memtable with no batch, and then the
	// file.
	splitMove atomic.Bool
	// noMove makes the engine move no pinned memtable, so that their memory
	// grows above the limit.
	noMove atomic.Bool
)
