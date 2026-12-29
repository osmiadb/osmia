package adjudicator_test

import (
	"encoding/binary"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// setClock is a clock that a test sets to any time, also to an earlier one.
// mono is separate from now so setting the wall clock back does not move the
// monotonic reading back.
type setClock struct {
	mu   sync.Mutex
	now  time.Time
	mono time.Duration
}

func (c *setClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *setClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *setClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func (c *setClock) advanceMono(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mono += d
}

var t0 = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// TestLeaderClockDoesNotGoBackWhenTheClockGoesBack checks that the LeaderClock
// uses the later of its last time and the time of the clock under it.
func TestLeaderClockDoesNotGoBackWhenTheClockGoesBack(t *testing.T) {
	base := &setClock{}
	l := adjudicator.NewLeaderClock(base, time.Time{})
	steps := []struct {
		name  string
		clock time.Time
		want  time.Time
	}{
		{"the first time", t0, t0},
		{"the clock moves forward", t0.Add(time.Second), t0.Add(time.Second)},
		{"the clock goes back", t0.Add(-time.Hour), t0.Add(time.Second)},
		{"the clock is still behind", t0.Add(time.Millisecond), t0.Add(time.Second)},
		{"the clock passes the last time", t0.Add(2 * time.Second), t0.Add(2 * time.Second)},
		{"the clock jumps forward", t0.Add(24 * time.Hour), t0.Add(24 * time.Hour)},
		{"the clock comes back from the jump", t0.Add(3 * time.Second), t0.Add(24 * time.Hour)},
	}
	for _, s := range steps {
		base.set(s.clock)
		if got := l.Now(); !got.Equal(s.want) {
			t.Fatalf("%s: the clock is at %s, and Now returned %s, want %s", s.name, s.clock, got, s.want)
		}
	}
}

// TestLeaderClockStartsAtTheFloor checks that the LeaderClock gives no time
// before its floor, which is the leader time of the last entry in the state.
func TestLeaderClockStartsAtTheFloor(t *testing.T) {
	floor := t0.Add(time.Hour)
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, floor)
	if got := l.Now(); !got.Equal(floor) {
		t.Fatalf("the clock is at %s before the floor %s, and Now returned %s, want the floor", t0, floor, got)
	}
	later := floor.Add(time.Second)
	base.set(later)
	if got := l.Now(); !got.Equal(later) {
		t.Fatalf("the clock is at %s after the floor %s, and Now returned %s, want the time of the clock", later, floor, got)
	}
}

// TestLeaderClockGivesWallClockTimes checks that the times of the LeaderClock
// have no monotonic clock reading. Before compares the monotonic readings of
// two times that both have one, and those readings do not go back when the wall
// clock goes back. With them, the LeaderClock would not see the clock of the
// operating system go back.
func TestLeaderClockGivesWallClockTimes(t *testing.T) {
	floor := clock.Real{}.Now()
	l := adjudicator.NewLeaderClock(clock.Real{}, floor)
	got := l.Now()
	if s := got.String(); strings.Contains(s, " m=") {
		t.Fatalf("Now returned %s, which has a monotonic clock reading", s)
	}
	if got.Before(floor) {
		t.Fatalf("Now returned %s, which is before the floor %s", got, floor)
	}
}

// TestLeaderClockTimesFollowTheOrderOfTheCalls checks that the times of a
// Leader that many callers read at once do not go back in the order of the
// calls, while the clock under it moves back and forth.
func TestLeaderClockTimesFollowTheOrderOfTheCalls(t *testing.T) {
	const callers, each = 8, 200
	base := &jumpClock{}
	l := adjudicator.NewLeaderClock(base, time.Time{})
	var (
		mu    sync.Mutex
		times []time.Time
	)
	calls := testworkers.Start(callers, func(int) error {
		for range each {
			// The lock makes the order of the slice the order of
			// the calls.
			mu.Lock()
			times = append(times, l.Now())
			mu.Unlock()
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(times); i++ {
		if times[i].Before(times[i-1]) {
			t.Fatalf("call %d of Now returned %s, which is before %s of call %d", i, times[i], times[i-1], i-1)
		}
	}
	if !base.wentBack() {
		t.Fatalf("the clock under the LeaderClock never went back, so the test checked nothing")
	}
}

// jumpClock moves forward by three seconds on each reading, except every
// third reading, on which it goes back by two seconds.
type jumpClock struct {
	mu      sync.Mutex
	reads   int
	offset  time.Duration
	elapsed time.Duration
	back    bool
}

func (c *jumpClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	if c.reads%3 == 0 {
		c.offset -= 2 * time.Second
		c.back = true
	} else {
		c.offset += 3 * time.Second
		c.elapsed += 3 * time.Second
	}
	return t0.Add(c.offset)
}

func (c *jumpClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *jumpClock) wentBack() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.back
}

// TestNowAtLeastMovesTheLeaderTimeToItsFloor checks that NowAtLeast returns
// no time before its floor, and that the leader time stays at or after the
// floor afterwards, while the clock under it is behind.
func TestNowAtLeastMovesTheLeaderTimeToItsFloor(t *testing.T) {
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, time.Time{})
	if got := l.NowAtLeast(time.Time{}); !got.Equal(t0) {
		t.Fatalf("NowAtLeast of the zero Time = %s, want the time of the clock %s", got, t0)
	}
	if got := l.NowAtLeast(t0.Add(-time.Second)); !got.Equal(t0) {
		t.Fatalf("NowAtLeast of a floor before the clock = %s, want the time of the clock %s", got, t0)
	}
	floor := t0.Add(time.Hour + time.Microsecond)
	if got := l.NowAtLeast(floor); !got.Equal(floor) {
		t.Fatalf("NowAtLeast of a floor after the clock = %s, want the floor %s", got, floor)
	}
	if got := l.Now(); !got.Equal(floor) {
		t.Fatalf("Now after NowAtLeast = %s, want the floor %s while the clock is behind it", got, floor)
	}
	if u := l.NewV7(); binary.BigEndian.Uint64(u[:8])>>16 < uint64(floor.UnixMilli()) {
		t.Fatalf("the UUID %x after NowAtLeast is before the millisecond of the floor %s", u, floor)
	}
	later := floor.Add(time.Second)
	base.set(later)
	if got := l.NowAtLeast(floor); !got.Equal(later) {
		t.Fatalf("NowAtLeast when the clock passed the floor = %s, want the time of the clock %s", got, later)
	}
}

func TestLeaderClockMonoNowDelegatesToBase(t *testing.T) {
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, t0.Add(time.Hour))
	m0 := l.MonoNow()
	if got := base.MonoNow().Sub(m0); got != 0 {
		t.Fatalf("initial MonoNow() mismatch: delta = %s", got)
	}
	base.set(t0.Add(-2 * time.Hour))
	if got := l.MonoNow().Sub(m0); got != 0 {
		t.Fatalf("backward wall move changed MonoNow() by %s, want 0", got)
	}
	base.advanceMono(5 * time.Second)
	if got := l.MonoNow().Sub(m0); got != 5*time.Second {
		t.Fatalf("MonoNow() moved by %s after base mono advanced 5s, want 5s", got)
	}
	if got := l.MonoNow().Sub(base.MonoNow()); got != 0 {
		t.Fatalf("MonoNow() did not delegate to base: delta = %s", got)
	}
}
