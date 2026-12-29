package adjudicator

import (
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// LeaderClock is the clock of the leader time: the commit timestamp of each
// entry, and the time of each snapshot. Its time never goes back. Now
// returns the later of two times: the time of the clock under it, and the
// last time that it returned. When the clock under it goes back, Now returns
// the last time again, until that clock passes it. When the clock under it
// jumps forward, the time of the LeaderClock jumps with it, and stays there
// when the clock comes back.
//
// The LeaderClock also gives the UUIDs of version 7, so that their
// milliseconds follow the leader time (NewV7). When a UUID needs a
// millisecond after the leader time, the leader time moves forward to the
// start of that millisecond. So Now also returns no time before the
// millisecond of a UUID that NewV7 returned.
//
// The Adjudicator reads the leader time of each entry from its LeaderClock.
// It reads the time and gives the entry its LSN under one lock, so that the
// leader times in LSN order do not go back. A new term starts its LeaderClock
// at the leader time of the last committed entry, so that the leader time
// does not go back across a restart or a change of the leader either.
//
// A LeaderClock is safe for concurrent use. The times that Now returns follow
// the order of the calls.
type LeaderClock struct {
	base clock.Clock

	mu   sync.Mutex
	last time.Time
	// ids is the state of the UUIDs of version 7.
	ids v7State
}

var _ clock.Clock = (*LeaderClock)(nil)

// NewLeaderClock returns a LeaderClock on the clock base whose times are never
// before floor. floor is the leader time of the last entry in the state: the
// leader time that the State Machine has after it applied every committed
// entry. The zero floor is the empty state, and puts no bound on the times.
func NewLeaderClock(base clock.Clock, floor time.Time) *LeaderClock {
	return &LeaderClock{base: base, last: wall(floor), ids: v7Start(floor)}
}

// Now returns the time of the clock under the LeaderClock, or the last
// leader time when that time is later. The last leader time is the last time
// that Now returned, or the start of the millisecond of the last UUID of
// NewV7 when that is later. Before the first call, the floor stands for the
// last time.
func (l *LeaderClock) Now() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.now()
}

// MonoNow returns the monotonic reading of the clock under the LeaderClock.
func (l *LeaderClock) MonoNow() clock.Mono { return l.base.MonoNow() }

// NowAtLeast returns the time that Now returns, or floor when floor is
// later. The leader time then moves forward to floor: no later call returns
// a time before it. So an entry whose leader time comes after a time of
// another shard, such as the commit time of an event that it stores, is
// after that time, also when the clock under the LeaderClock is behind the
// clock of the other shard. The next UUID of NewV7 takes the millisecond of
// floor or a later one.
func (l *LeaderClock) NowAtLeast(floor time.Time) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := wall(floor); l.last.Before(f) {
		l.last = f
	}
	return l.now()
}

// ReserveClosedTime closes all timestamps at or before the returned time.
// Under mu, it reads closed from now and sets last to closed + 1ns so every
// subsequent call to Now or NowAtLeast returns a time strictly after closed.
func (l *LeaderClock) ReserveClosedTime() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	closed := l.now()
	l.last = closed.Add(time.Nanosecond)
	return closed
}

// now is Now for a caller that holds mu.
func (l *LeaderClock) now() time.Time {
	t := wall(l.base.Now())
	goesBack := defectOn(defectLeaderTimeGoesBack)
	if t.Before(l.last) && !goesBack {
		return l.last
	}
	l.last = t
	return t
}

// wall returns t without its monotonic clock reading. When two times both
// have a monotonic reading, Before compares those readings and ignores the
// wall clock. The monotonic reading does not follow a jump of the wall
// clock, so a comparison of two such times does not see the clock go back.
// The leader time is a wall clock time, so the LeaderClock compares wall
// clock times only.
func wall(t time.Time) time.Time { return t.Round(0) }
