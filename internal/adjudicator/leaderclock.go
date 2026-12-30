package adjudicator

import (
	"sync"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// LeaderClock is the clock of the stamp: the strictly increasing logical
// timestamp (HLC) in whole microseconds assigned to each entry.
//
// Next computes max(last + 1us, W, cause + 1us), where W is the OS clock
// rounded down to whole microseconds. Now moves last up to W without taking a
// stamp, so no later entry receives a stamp before a time the server returned.
// ReserveClosedTime closes last so the next stamp is strictly after it.
//
// The LeaderClock also gives the UUIDs of version 7, so that their
// milliseconds follow the stamp (NewV7). When a UUID needs a millisecond after
// the stamp, last moves forward to the start of that millisecond.
//
// A LeaderClock is safe for concurrent use.
type LeaderClock struct {
	base clock.Clock

	mu   sync.Mutex
	last opt.Val[ids.Stamp]
	// ids is the state of the UUIDs of version 7.
	ids v7State
}

// NewLeaderClock returns a LeaderClock on the clock base whose stamps are
// never before floor. floor is the stamp of the last entry in the state, or
// None for an empty state.
func NewLeaderClock(base clock.Clock, floor opt.Val[ids.Stamp]) *LeaderClock {
	var v7 v7State
	if f, ok := floor.Get(); ok {
		v7 = v7Start(f)
	}
	return &LeaderClock{base: base, last: floor, ids: v7}
}

// peekNow returns the later of W and the last stamp without moving last.
func (l *LeaderClock) peekNow() ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := ids.StampOf(l.base.Now())
	if last, ok := l.last.Get(); ok && t < last && !defectOn(defectLeaderTimeGoesBack) {
		return last
	}
	return t
}

// Now returns the later of W and the last stamp, moving last up to W without
// taking a stamp.
func (l *LeaderClock) Now() ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.now()
}

// MonoNow returns the monotonic reading of the clock under the LeaderClock.
func (l *LeaderClock) MonoNow() clock.Mono { return l.base.MonoNow() }

// Next returns max(last + 1us, W, cause + 1us) and records it as last.
func (l *LeaderClock) Next(cause opt.Val[ids.Stamp]) ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := l.peekNext(cause)
	l.last = opt.Some(t)
	return t
}

// PeekNext returns max(last + 1us, W, cause + 1us) without recording it as
// last, so callers that may retry preload or append nothing do not burn a stamp.
func (l *LeaderClock) PeekNext(cause opt.Val[ids.Stamp]) ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peekNext(cause)
}

// TryTake records stamp as last if it is strictly after the current last
// stamp (or if last is unset). It returns false when another caller moved last
// to or past stamp after PeekNext.
func (l *LeaderClock) TryTake(stamp ids.Stamp) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if last, ok := l.last.Get(); ok && stamp <= last && !defectOn(defectLeaderTimeGoesBack) {
		return false
	}
	l.last = opt.Some(stamp)
	return true
}

func (l *LeaderClock) peekNext(cause opt.Val[ids.Stamp]) ids.Stamp {
	t := ids.StampOf(l.base.Now())
	if last, ok := l.last.Get(); ok && !defectOn(defectLeaderTimeGoesBack) {
		if next := last.Next(); next > t {
			t = next
		}
	}
	if c, ok := cause.Get(); ok {
		if next := c.Next(); next > t {
			t = next
		}
	}
	return t
}

// ReserveClosedTime closes all stamps at or before the returned stamp. Under
// mu, it reads closed from now and sets last to closed + 1us so every
// subsequent call to Now or Next returns a stamp strictly after closed.
func (l *LeaderClock) ReserveClosedTime() ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	closed := l.now()
	l.last = opt.Some(closed.Next())
	return closed
}

// now is Now for a caller that holds mu.
func (l *LeaderClock) now() ids.Stamp {
	t := ids.StampOf(l.base.Now())
	if last, ok := l.last.Get(); ok && t < last && !defectOn(defectLeaderTimeGoesBack) {
		return last
	}
	l.last = opt.Some(t)
	return t
}
