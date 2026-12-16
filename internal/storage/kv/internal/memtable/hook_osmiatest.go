//go:build osmiatest

package memtable

import "sync/atomic"

// onLinkLoaded, when it holds a function, runs after a seek loads a link. A
// test sets it to run Insert at a chosen point of a read.
var onLinkLoaded atomic.Pointer[func()]

// linkLoaded runs onLinkLoaded.
func linkLoaded() {
	if fn := onLinkLoaded.Load(); fn != nil {
		(*fn)()
	}
}
