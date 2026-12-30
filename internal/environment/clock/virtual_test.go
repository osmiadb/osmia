package clock_test

import (
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// setClock is a base clock whose time the test sets. It makes no timers.
type setClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func (c *setClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *setClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *setClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.elapsed += d
}

// read checks that the reading of v is at want, and frozen as frozen.
func read(t *testing.T, v *clock.Virtual, want time.Time, frozen bool) {
	t.Helper()
	if r := v.Read(); !r.Now.Equal(clock.WallOf(want)) || r.Frozen != frozen {
		t.Errorf("the virtual clock reads %s, frozen %v, want %s, frozen %v", r.Now.Time(), r.Frozen, want, frozen)
	}
}

// advance advances v by d, and fails the test when the advance fails.
func advance(t *testing.T, v *clock.Virtual, d time.Duration) clock.Reading {
	t.Helper()
	r, err := v.Advance(d)
	if err != nil {
		t.Fatalf("Advance(%s): %v", d, err)
	}
	return r
}

// A Virtual starts at the time of its base clock and moves with it, plus
// the total of the advances.
func TestAVirtualClockFollowsItsBaseUntilItFreezes(t *testing.T) {
	base := &setClock{now: t0}
	v := clock.NewVirtual(base)
	read(t, v, t0, false)
	base.add(time.Minute)
	if r := advance(t, v, time.Hour); !r.Now.Equal(clock.WallOf(t0.Add(time.Minute+time.Hour))) || r.Frozen {
		t.Errorf("Advance(1h) = %+v, want %s and not frozen", r, t0.Add(time.Minute+time.Hour))
	}
	base.add(time.Second)
	read(t, v, t0.Add(time.Minute+time.Hour+time.Second), false)
}

// A frozen Virtual stands at the time at which it froze while real time
// passes, and moves only by its advances. A second Freeze changes nothing.
// Unfreeze makes it run again from the time at which it stands, with no
// jump for the time for which it stood frozen.
func TestAFrozenVirtualClockMovesOnlyByItsAdvances(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		start := v.WallNow().Time()
		sleep(t, time.Second)
		r := v.Freeze()
		if at := start.Add(time.Second); !r.Now.Equal(clock.WallOf(at)) || !r.Frozen {
			t.Fatalf("Freeze() = %+v, want %s and frozen", r, at)
		}
		sleep(t, time.Hour)
		read(t, v, r.Now.Time(), true)
		if again := v.Freeze(); again != r {
			t.Errorf("a second Freeze() = %+v, want %+v", again, r)
		}
		if a := advance(t, v, time.Minute); !a.Now.Equal(r.Now.Add(time.Minute)) || !a.Frozen {
			t.Errorf("Advance(1m) of a frozen clock = %+v, want %s and frozen", a, r.Now.Add(time.Minute).Time())
		}
		sleep(t, time.Hour)
		at := r.Now.Time().Add(time.Minute)
		read(t, v, at, true)
		if u := v.Unfreeze(); !u.Now.Equal(clock.WallOf(at)) || u.Frozen {
			t.Fatalf("Unfreeze() = %+v, want %s and not frozen", u, at)
		}
		read(t, v, at, false)
		sleep(t, time.Second)
		read(t, v, at.Add(time.Second), false)
		if u := v.Unfreeze(); !u.Now.Equal(clock.WallOf(at.Add(time.Second))) || u.Frozen {
			t.Errorf("Unfreeze() of a clock that runs = %+v, want %s and not frozen", u, at.Add(time.Second))
		}
		advance(t, v, time.Minute)
		sleep(t, time.Second)
		read(t, v, at.Add(2*time.Second+time.Minute), false)
		if f := v.Freeze(); !f.Now.Equal(clock.WallOf(at.Add(2*time.Second + time.Minute))) {
			t.Errorf("Freeze() after a resume = %+v, want %s", f, at.Add(2*time.Second+time.Minute))
		}
	})
}

// An advance that is not positive, that passes the largest total of the
// advances, or that passes the last time of a timestamp fails, and does not
// move the clock.
func TestAVirtualClockRefusesAdvancesPastItsLimits(t *testing.T) {
	last := time.Date(9999, time.December, 31, 23, 59, 59, 999_999_999, time.UTC)
	for _, c := range []struct {
		name  string
		start time.Time
		first time.Duration
		d     time.Duration
		want  string
	}{
		{"zero", t0, 0, 0, "moves only forward"},
		{"negative", t0, 0, -time.Nanosecond, "moves only forward"},
		{"past the total", t0, 200 * 365 * 24 * time.Hour, 100 * 365 * 24 * time.Hour, "the total advance would pass"},
		{"past the last time", last.Add(-time.Hour), 0, time.Hour + time.Nanosecond, "the last time of a timestamp"},
	} {
		for _, freeze := range []bool{false, true} {
			v := clock.NewVirtual(&setClock{now: c.start})
			if c.first > 0 {
				advance(t, v, c.first)
			}
			if freeze {
				v.Freeze()
			}
			before := v.Read()
			if r, err := v.Advance(c.d); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s, frozen %v: Advance(%s) = %+v, %v, want an error with %q", c.name, freeze, c.d, r, err, c.want)
			}
			read(t, v, before.Now.Time(), freeze)
		}
	}
	v := clock.NewVirtual(&setClock{now: last.Add(-time.Hour)})
	if r := advance(t, v, time.Hour); !r.Now.Equal(clock.WallOf(last)) {
		t.Errorf("Advance to the last time of a timestamp = %+v, want %s", r, last)
	}
}

// A timer of a Virtual on a base that does not run fires at the advance
// that reaches its deadline, with the time after that advance, and not
// before. Timers fire in the order of their deadlines.
func TestATimerOfAVirtualClockFiresAtTheAdvanceToItsDeadline(t *testing.T) {
	v := clock.NewVirtual(&setClock{now: t0})
	second := clock.NewTimer(v, 2*time.Hour)
	first := clock.NewTimer(v, time.Hour)
	advance(t, v, time.Hour-time.Nanosecond)
	if fired(first) || fired(second) {
		t.Fatal("a timer fired before its deadline")
	}
	advance(t, v, time.Nanosecond)
	if fired(second) {
		t.Error("the timer of 2h fired at 1h")
	}
	if at := firedAt(t, first); !at.Equal(t0.Add(time.Hour)) {
		t.Errorf("the timer of 1h fired at %s, want %s", at, t0.Add(time.Hour))
	}
	advance(t, v, 2*time.Hour)
	if at := firedAt(t, second); !at.Equal(t0.Add(3 * time.Hour)) {
		t.Errorf("the timer of 2h fired at %s, want the time after the advance, %s", at, t0.Add(3*time.Hour))
	}
	if first.Stop() || second.Stop() {
		t.Error("Stop of a timer that fired reported that it stopped it")
	}
}

// A stopped timer of a Virtual never fires, and only its first Stop reports
// that it stopped it. A timer whose duration is not positive has fired.
func TestAStoppedTimerOfAVirtualClockNeverFires(t *testing.T) {
	v := clock.NewVirtual(&setClock{now: t0})
	stopped := clock.NewTimer(v, time.Minute)
	kept := clock.NewTimer(v, time.Minute)
	if !stopped.Stop() {
		t.Fatal("Stop of a timer that did not fire reported that it did not stop it")
	}
	if stopped.Stop() {
		t.Error("a second Stop reported that it stopped the timer")
	}
	advance(t, v, time.Hour)
	if fired(stopped) {
		t.Error("a stopped timer fired")
	}
	if !fired(kept) {
		t.Error("the timer that was not stopped did not fire")
	}
	now := clock.NewTimer(v, 0)
	if at := firedAt(t, now); !at.Equal(t0.Add(time.Hour)) {
		t.Errorf("a timer of 0 fired at %s, want %s", at, t0.Add(time.Hour))
	}
	if now.Stop() {
		t.Error("Stop of a timer of 0 reported that it stopped it")
	}
}

// Freeze fires each timer whose deadline the base clock passed, at the time
// at which the clock stands.
func TestFreezeFiresTheTimersWhoseDeadlineCame(t *testing.T) {
	base := &setClock{now: t0}
	v := clock.NewVirtual(base)
	due := clock.NewTimer(v, time.Minute)
	later := clock.NewTimer(v, time.Hour)
	base.add(2 * time.Minute)
	if fired(due) {
		t.Fatal("a timer of a clock on a base that does not run fired without an advance or a freeze")
	}
	v.Freeze()
	if at := firedAt(t, due); !at.Equal(t0.Add(2 * time.Minute)) {
		t.Errorf("the due timer fired at %s, want %s", at, t0.Add(2*time.Minute))
	}
	if fired(later) {
		t.Error("Freeze fired a timer whose deadline did not come")
	}
}

// A timer of a Virtual on Real fires when the time of the operating system
// reaches its deadline while the clock runs, and does not fire while the
// clock stands frozen. An advance moves its deadline nearer, and an
// unfreeze makes it wait for the rest of its time.
func TestATimerOfAVirtualClockOnRealFiresOnTheVirtualTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		start := v.WallNow().Time()
		tm := clock.NewTimer(v, 10*time.Second)
		advance(t, v, 4*time.Second)
		sleep(t, 6*time.Second-time.Nanosecond)
		if fired(tm) {
			t.Fatal("the timer fired before its deadline")
		}
		sleep(t, time.Nanosecond)
		if at := firedAt(t, tm); !at.Equal(start.Add(10 * time.Second)) {
			t.Errorf("the timer fired at %s, want %s", at, start.Add(10*time.Second))
		}

		tm = clock.NewTimer(v, 10*time.Second)
		sleep(t, 3*time.Second)
		v.Freeze()
		sleep(t, time.Hour)
		if fired(tm) {
			t.Fatal("the timer fired while the clock stood frozen")
		}
		v.Unfreeze()
		sleep(t, 7*time.Second-time.Nanosecond)
		if fired(tm) {
			t.Fatal("the timer fired before the rest of its time passed after the unfreeze")
		}
		sleep(t, time.Nanosecond)
		if !fired(tm) {
			t.Error("the timer did not fire when the rest of its time passed after the unfreeze")
		}

		tm = clock.NewTimer(v, 10*time.Second)
		v.Freeze()
		advance(t, v, 10*time.Second)
		if !fired(tm) {
			t.Error("the advance of a frozen clock to the deadline did not fire the timer")
		}
	})
}

func TestWallValueStripsMonoAndUsesUTC(t *testing.T) {
	var zero clock.Wall
	if !zero.IsZero() {
		t.Fatal("zero Wall reported IsZero() == false")
	}
	if got := clock.WallOf(time.Time{}); !got.IsZero() || got != zero {
		t.Fatalf("WallOf(zero) = %+v, want zero Wall", got)
	}
	loc := time.FixedZone("UTC+9", 9*3600)
	local := clock.Deadline(clock.Monotonic()).In(loc)
	w := clock.WallOf(local)
	if w.IsZero() {
		t.Fatal("WallOf(now) reported IsZero() == true")
	}
	if s := w.Time().String(); strings.Contains(s, " m=") {
		t.Fatalf("Wall.Time() kept monotonic reading: %s", s)
	}
	if w.Time().Location() != time.UTC {
		t.Fatalf("Wall.Time() location = %v, want UTC", w.Time().Location())
	}
	w2 := w.Add(5 * time.Second)
	if !w.Before(w2) || w2.Before(w) || !w2.After(w) || w.After(w2) || w.Equal(w2) || !w.Equal(clock.WallOf(local)) {
		t.Fatalf("Wall ordering wrong for %v and %v", w.Time(), w2.Time())
	}
	if s := w2.Time().String(); strings.Contains(s, " m=") || w2.Time().Location() != time.UTC {
		t.Fatalf("Wall.Add returned non-UTC or monotonic time: %s", s)
	}
	if diff := w2.EpochMicros() - w.EpochMicros(); diff != 5_000_000 {
		t.Fatalf("EpochMicros diff = %d, want 5000000", diff)
	}
}

func TestMonoValueAndFromElapsed(t *testing.T) {
	var zero clock.Mono
	if !zero.IsZero() {
		t.Fatal("zero Mono reported IsZero() == false")
	}
	m0 := clock.MonoFromElapsed(0)
	if m0.IsZero() {
		t.Fatal("MonoFromElapsed(0) reported IsZero() == true")
	}
	m1 := m0.Add(5 * time.Second)
	if !m0.Before(m1) || m1.Before(m0) || m0.Before(m0) {
		t.Fatalf("Before ordering wrong for %v and %v", m0, m1)
	}
	if got := m1.Sub(m0); got != 5*time.Second {
		t.Fatalf("m1.Sub(m0) = %s, want 5s", got)
	}
}

func TestVirtualMonoStandsWhileFrozenAndMovesByAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		start := v.MonoNow()
		e0 := clock.ElapsedNow(v)
		sleep(t, time.Second)
		if got := v.MonoNow().Sub(start); got != time.Second {
			t.Fatalf("running MonoNow() moved by %s after 1s, want 1s", got)
		}
		advance(t, v, 2*time.Minute)
		if got := v.MonoNow().Sub(start); got != 2*time.Minute+time.Second {
			t.Fatalf("running MonoNow() moved by %s after 1s and Advance(2m), want 2m1s", got)
		}

		v.Freeze()
		frozenAt := v.MonoNow()
		sleep(t, time.Hour)
		if got := v.MonoNow().Sub(frozenAt); got != 0 {
			t.Fatalf("frozen MonoNow() moved by %s while base moved 1h, want 0", got)
		}
		advance(t, v, 5*time.Minute)
		if got := v.MonoNow().Sub(frozenAt); got != 5*time.Minute {
			t.Fatalf("frozen MonoNow() moved by %s after Advance(5m), want 5m", got)
		}
		sleep(t, time.Hour)
		if got := v.MonoNow().Sub(frozenAt); got != 5*time.Minute {
			t.Fatalf("frozen MonoNow() moved by %s after another 1h sleep, want 5m", got)
		}

		wantElapsed := 2*time.Hour + time.Second + 7*time.Minute
		if got := clock.ElapsedNow(v).Sub(e0); got != wantElapsed {
			t.Fatalf("ElapsedNow() moved by %s across freeze and advances, want %s", got, wantElapsed)
		}

		v.Unfreeze()
		if got := v.MonoNow().Sub(frozenAt); got != 5*time.Minute {
			t.Fatalf("MonoNow() right after Unfreeze() moved to %s, want 5m", got)
		}
		sleep(t, time.Second)
		if got := v.MonoNow().Sub(frozenAt); got != 5*time.Minute+time.Second {
			t.Fatalf("MonoNow() 1s after Unfreeze() moved to %s, want 5m1s", got)
		}
		advance(t, v, time.Minute)
		if got := v.MonoNow().Sub(frozenAt); got != 6*time.Minute+time.Second {
			t.Fatalf("MonoNow() after resumed Advance(1m) moved to %s, want 6m1s", got)
		}
	})
}

func TestElapsedSnapshotNowModes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		s0 := clock.ElapsedSnapshotNow(v)
		if s0.Frozen {
			t.Fatal("initial Virtual snapshot reported Frozen=true")
		}
		if s0.Elapsed != s0.Mono {
			t.Fatalf("following Real snapshot Elapsed=%v != Mono=%v", s0.Elapsed, s0.Mono)
		}
		sleep(t, time.Second)
		advance(t, v, 2*time.Minute)
		s1 := clock.ElapsedSnapshotNow(v)
		if s1.Frozen || s1.Elapsed.Sub(s0.Elapsed) != 2*time.Minute+time.Second || s1.Mono.Sub(s0.Mono) != 2*time.Minute+time.Second {
			t.Fatalf("following snapshot delta = (elapsed+%s, mono+%s, frozen=%t), want (2m1s, 2m1s, false)",
				s1.Elapsed.Sub(s0.Elapsed), s1.Mono.Sub(s0.Mono), s1.Frozen)
		}

		v.Freeze()
		sleep(t, time.Hour)
		s2 := clock.ElapsedSnapshotNow(v)
		if !s2.Frozen || s2.Elapsed.Sub(s1.Elapsed) != time.Hour || s2.Mono.Sub(s1.Mono) != 0 {
			t.Fatalf("frozen snapshot delta = (elapsed+%s, mono+%s, frozen=%t), want (1h, 0, true)",
				s2.Elapsed.Sub(s1.Elapsed), s2.Mono.Sub(s1.Mono), s2.Frozen)
		}
		advance(t, v, 5*time.Minute)
		s3 := clock.ElapsedSnapshotNow(v)
		if !s3.Frozen || s3.Elapsed.Sub(s2.Elapsed) != 5*time.Minute || s3.Mono.Sub(s2.Mono) != 5*time.Minute {
			t.Fatalf("frozen advance snapshot delta = (elapsed+%s, mono+%s, frozen=%t), want (5m, 5m, true)",
				s3.Elapsed.Sub(s2.Elapsed), s3.Mono.Sub(s2.Mono), s3.Frozen)
		}

		v.Unfreeze()
		sleep(t, time.Second)
		s4 := clock.ElapsedSnapshotNow(v)
		if s4.Frozen || s4.Elapsed.Sub(s3.Elapsed) != time.Second || s4.Mono.Sub(s3.Mono) != time.Second {
			t.Fatalf("resumed snapshot delta = (elapsed+%s, mono+%s, frozen=%t), want (1s, 1s, false)",
				s4.Elapsed.Sub(s3.Elapsed), s4.Mono.Sub(s3.Mono), s4.Frozen)
		}
	})
}
