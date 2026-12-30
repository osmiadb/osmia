package adjudicator_test

import (
	"encoding/binary"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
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

func (c *setClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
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
// uses the later of its last stamp and the time of the clock under it.
func TestLeaderClockDoesNotGoBackWhenTheClockGoesBack(t *testing.T) {
	base := &setClock{}
	l := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	steps := []struct {
		name  string
		clock time.Time
		want  ids.Stamp
	}{
		{"the first time", t0, ids.StampOf(t0)},
		{"the clock moves forward", t0.Add(time.Second), ids.StampOf(t0.Add(time.Second))},
		{"the clock goes back", t0.Add(-time.Hour), ids.StampOf(t0.Add(time.Second))},
		{"the clock is still behind", t0.Add(time.Millisecond), ids.StampOf(t0.Add(time.Second))},
		{"the clock passes the last time", t0.Add(2 * time.Second), ids.StampOf(t0.Add(2 * time.Second))},
		{"the clock jumps forward", t0.Add(24 * time.Hour), ids.StampOf(t0.Add(24 * time.Hour))},
		{"the clock comes back from the jump", t0.Add(3 * time.Second), ids.StampOf(t0.Add(24 * time.Hour))},
	}
	for _, s := range steps {
		base.set(s.clock)
		if got := l.StampNow(); got != s.want {
			t.Fatalf("%s: the clock is at %s, and StampNow returned %d, want %d", s.name, s.clock, got, s.want)
		}
		if got := l.Now(); got != ids.EpochMicrosOf(s.clock) {
			t.Fatalf("%s: the clock is at %s, and Now returned %d, want %d", s.name, s.clock, got, ids.EpochMicrosOf(s.clock))
		}
	}
}

// TestLeaderClockStartsAtTheFloor checks that the LeaderClock gives no stamp
// before its floor, which is the stamp of the last entry in the state.
func TestLeaderClockStartsAtTheFloor(t *testing.T) {
	floor := ids.StampOf(t0.Add(time.Hour))
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, opt.Some(floor))
	if got := l.StampNow(); got != floor {
		t.Fatalf("the clock is at %s before the floor %d, and StampNow returned %d, want the floor", t0, floor, got)
	}
	if got := l.Now(); got != ids.EpochMicrosOf(t0) {
		t.Fatalf("the clock is at %s before the floor %d, and Now returned %d, want %d", t0, floor, got, ids.EpochMicrosOf(t0))
	}
	later := t0.Add(time.Hour + time.Second)
	base.set(later)
	if got := l.StampNow(); got != ids.StampOf(later) {
		t.Fatalf("the clock is at %s after the floor %d, and StampNow returned %d, want the time of the clock", later, floor, got)
	}
}

// TestLeaderClockGivesWallClockTimes checks that the times derived from the
// LeaderClock have no monotonic clock reading and stay at or after the floor.
func TestLeaderClockGivesWallClockTimes(t *testing.T) {
	floor := ids.StampOf(clock.Real{}.WallNow().Time())
	l := adjudicator.NewLeaderClock(clock.Real{}, opt.Some(floor))
	got := l.StampNow()
	if s := got.Time().String(); strings.Contains(s, " m=") {
		t.Fatalf("StampNow().Time() returned %s, which has a monotonic clock reading", s)
	}
	if got < floor {
		t.Fatalf("StampNow returned %d, which is before the floor %d", got, floor)
	}
}

// TestLeaderClockTimesFollowTheOrderOfTheCalls checks that the stamps of a
// LeaderClock that many callers read at once do not go back in the order of
// the calls, and Next strictly advances on every call while the clock under
// it moves back and forth.
func TestLeaderClockTimesFollowTheOrderOfTheCalls(t *testing.T) {
	const callers, each = 8, 200
	base := &jumpClock{}
	l := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	var (
		mu     sync.Mutex
		stamps []ids.Stamp
	)
	calls := testworkers.Start(callers, func(int) error {
		for range each {
			mu.Lock()
			s, _ := l.Next(opt.None[ids.Stamp]())
			stamps = append(stamps, s)
			mu.Unlock()
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(stamps); i++ {
		if stamps[i] <= stamps[i-1] {
			t.Fatalf("call %d of Next returned %d, which is not after %d of call %d", i, stamps[i], stamps[i-1], i-1)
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

func (c *jumpClock) WallNow() clock.Wall {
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
	return clock.WallOf(t0.Add(c.offset))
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

// TestNextComputesMaxOfLastPlusOneWAndCausePlusOne checks that Next returns
// max(last+1us, W, cause+1us) and that Now raises last without taking a stamp.
func TestNextComputesMaxOfLastPlusOneWAndCausePlusOne(t *testing.T) {
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, opt.None[ids.Stamp]())
	s0 := ids.StampOf(t0)
	if got, date := l.Next(opt.None[ids.Stamp]()); got != s0 || date != ids.EpochMicrosOf(t0) {
		t.Fatalf("first Next(None) = (%d, %d), want (%d, %d)", got, date, s0, ids.EpochMicrosOf(t0))
	}
	// Standing W: Next must advance by 1us while date stays W.
	if got, date := l.Next(opt.None[ids.Stamp]()); got != s0.Next() || date != ids.EpochMicrosOf(t0) {
		t.Fatalf("second Next(None) with standing W = (%d, %d), want (%d, %d)", got, date, s0.Next(), ids.EpochMicrosOf(t0))
	}
	// Past cause: ignored.
	if got, date := l.Next(opt.Some(s0.Sub(1_000_000))); got != s0+2 || date != ids.EpochMicrosOf(t0) {
		t.Fatalf("Next(past cause) = (%d, %d), want (%d, %d)", got, date, s0+2, ids.EpochMicrosOf(t0))
	}
	// Future cause: returns cause + 1us for stamp and W for date.
	cause := ids.StampOf(t0.Add(time.Hour + time.Microsecond))
	if got, date := l.Next(opt.Some(cause)); got != cause.Next() || date != ids.EpochMicrosOf(t0) {
		t.Fatalf("Next(future cause) = (%d, %d), want (%d, %d)", got, date, cause.Next(), ids.EpochMicrosOf(t0))
	}
	if got := l.StampNow(); got != cause.Next() {
		t.Fatalf("StampNow after Next(cause) = %d, want %d while clock is behind", got, cause.Next())
	}
	if got := l.Now(); got != ids.EpochMicrosOf(t0) {
		t.Fatalf("Now after Next(cause) = %d, want %d while clock is behind", got, ids.EpochMicrosOf(t0))
	}
	if u := l.NewV7(); binary.BigEndian.Uint64(u[:8])>>16 < uint64(cause.Next().Time().UnixMilli()) {
		t.Fatalf("the UUID %x after Next(cause) is before the millisecond of %d", u, cause.Next())
	}
	// Now moves last up to W without taking a stamp; Next advances past Now.
	jumped := t0.Add(2 * time.Hour)
	base.set(jumped)
	if got := l.Now(); got != ids.EpochMicrosOf(jumped) {
		t.Fatalf("Now after jump = %d, want %d", got, ids.EpochMicrosOf(jumped))
	}
	base.set(jumped.Add(-time.Second))
	if got, date := l.Next(opt.None[ids.Stamp]()); got != ids.StampOf(jumped).Next() || date != ids.EpochMicrosOf(jumped.Add(-time.Second)) {
		t.Fatalf("Next after Now and -1s W = (%d, %d), want (%d, %d)", got, date, ids.StampOf(jumped).Next(), ids.EpochMicrosOf(jumped.Add(-time.Second)))
	}
}

func TestLeaderClockMonoNowDelegatesToBase(t *testing.T) {
	base := &setClock{now: t0}
	l := adjudicator.NewLeaderClock(base, opt.Some(ids.StampOf(t0.Add(time.Hour))))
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
