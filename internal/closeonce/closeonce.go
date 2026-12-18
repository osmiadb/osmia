// Package closeonce holds Once, which runs the release of a pin at most one
// time.
//
// A reader handle that pins a resource, such as a snapshot or a file, frees
// the pin in its Close. A caller may close such a handle twice, as a
// deferred Close after an explicit one does. Once makes the second Close do
// nothing and return nil, so the pin is never released twice.
//
// Once is only for such an idempotent release. A handle whose methods must
// fail after Close, with an error such as ErrClosed, keeps that state in its
// own type: Once does not report whether a call was the first.
//
// The zero Once is ready to use. A Once must not be copied after its first
// use.
package closeonce

import "sync/atomic"

// Once runs one release.
type Once struct {
	done atomic.Bool
}

// Do calls release and returns its error on the first call of Do. Each
// later call returns nil and does not call release. When calls run at the
// same time, one of them calls release, and the others return nil at once,
// maybe before release returns.
func (o *Once) Do(release func() error) error {
	if !o.done.CompareAndSwap(false, true) {
		return nil
	}
	return release()
}
