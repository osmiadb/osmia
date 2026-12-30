package adjudicator

import (
	"sync"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// LeaderClock owns both the monotonic stamp (HLC) and the wall-clock date W
// in whole microseconds.
//
// The date is always W rounded down to whole microseconds. Next reads W once
// and returns (max(last + 1us, W, cause + 1us), W), updating last to the new
// stamp. Now returns W and still moves last up to W without taking a stamp, so
// no later stamp precedes a date that was given out. StampNow returns
// max(last, W) and moves last up to W. ReserveClosedTime closes last so the
// next stamp is strictly after it.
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

// peekDate returns W in whole microseconds without moving last.
func (l *LeaderClock) peekDate() ids.EpochMicros {
	return l.base.WallNow().EpochMicros()
}

// StampNow returns the later of W and the last stamp, moving last up to W
// without taking a stamp.
func (l *LeaderClock) StampNow() ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stampNow()
}

// Now returns the date W in whole microseconds and moves last stamp up to W
// without taking a stamp, so no later stamp precedes a date given out.
func (l *LeaderClock) Now() ids.EpochMicros {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.base.WallNow()
	date := w.EpochMicros()
	t := ids.StampOf(w.Time())
	if last, ok := l.last.Get(); !ok || t > last || defectOn(defectLeaderTimeGoesBack) {
		l.last = opt.Some(t)
	}
	return date
}

// MonoNow returns the monotonic reading of the clock under the LeaderClock.
func (l *LeaderClock) MonoNow() clock.Mono { return l.base.MonoNow() }

// Next reads W once and returns (max(last + 1us, W, cause + 1us), W),
// recording the returned stamp as last.
func (l *LeaderClock) Next(cause opt.Val[ids.Stamp]) (ids.Stamp, ids.EpochMicros) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.base.WallNow()
	date := w.EpochMicros()
	t := ids.StampOf(w.Time())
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
	l.last = opt.Some(t)
	return t, date
}

// ReserveClosedTime closes all stamps at or before the returned stamp. Under
// mu, it reads closed from stampNow and sets last to closed + 1us so every
// subsequent stamp is strictly after closed.
func (l *LeaderClock) ReserveClosedTime() ids.Stamp {
	closed, _ := l.ReserveClosedCut()
	return closed
}

// ReserveClosedCut closes all stamps at or before the returned stamp and
// returns the wall-clock date W read at the same instant.
func (l *LeaderClock) ReserveClosedCut() (ids.Stamp, ids.EpochMicros) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.base.WallNow()
	date := w.EpochMicros()
	closed := ids.StampOf(w.Time())
	if last, ok := l.last.Get(); ok && closed < last && !defectOn(defectLeaderTimeGoesBack) {
		closed = last
	}
	l.last = opt.Some(closed.Next())
	return closed, date
}

// stampNow is StampNow for a caller that holds mu.
func (l *LeaderClock) stampNow() ids.Stamp {
	t := ids.StampOf(l.base.WallNow().Time())
	if last, ok := l.last.Get(); ok && t < last && !defectOn(defectLeaderTimeGoesBack) {
		return last
	}
	l.last = opt.Some(t)
	return t
}
