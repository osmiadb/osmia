package sim_test

import (
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

var epoch = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// refElapsed computes the elapsed time of a clock with drift at virtual time
// t on big integers.
func refElapsed(t time.Duration, drift int64) time.Duration {
	p := new(big.Int).Mul(big.NewInt(int64(t)), big.NewInt(drift))
	p.Quo(p, big.NewInt(1_000_000)) // rounds toward zero
	return t + time.Duration(p.Int64())
}

// runTo runs the steps of s until its time reaches at, and returns the
// number of steps that it ran.
func runTo(s *sim.Scheduler, at time.Duration) int {
	n := 0
	s.At(at, "test/stop", func() {})
	for s.Now() < at && s.Step() {
		n++
	}
	return n
}

func TestNodeClockDriftIsExact(t *testing.T) {
	r := sim.Stream(5, "test/drift")
	times := []time.Duration{0, 1, 999_999, 1_000_000, time.Hour, 1 << 62}
	for range 200 {
		times = append(times, time.Duration(r.Int64N(1<<62)))
	}
	for _, drift := range []int64{-100, -99, -1, 0, 1, 37, 100} {
		for _, at := range times {
			s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 1})
			c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: drift})
			runTo(s, at)
			want := refElapsed(at, drift)
			if got := c.Elapsed(); got != want {
				t.Fatalf("drift %d at %d: elapsed %d; want %d", drift, at, got, want)
			}
			if at < 100*365*24*time.Hour {
				if got := c.WallNow(); !got.Equal(clock.WallOf(epoch.Add(want))) {
					t.Fatalf("drift %d at %d: now %s; want %s", drift, at, got.Time(), epoch.Add(want))
				}
			}
		}
	}
}

func TestDrawClockRanges(t *testing.T) {
	seen := map[int64]bool{}
	for seed := range uint64(300) {
		cfg := sim.DrawClock(seed, 3, epoch)
		if cfg != sim.DrawClock(seed, 3, epoch) {
			t.Fatalf("seed %d: two draws differ", seed)
		}
		if cfg.DriftPPM < -sim.MaxDriftPPM || cfg.DriftPPM > sim.MaxDriftPPM || cfg.Offset < -sim.MaxOffset || cfg.Offset > sim.MaxOffset {
			t.Fatalf("seed %d: config %+v is out of range", seed, cfg)
		}
		if cfg.Actor != sim.TickActor(3) {
			t.Fatalf("seed %d: actor %s; want %s", seed, cfg.Actor, sim.TickActor(3))
		}
		seen[cfg.DriftPPM] = true
	}
	if len(seen) < 100 {
		t.Errorf("300 seeds drew %d drifts; want a spread", len(seen))
	}
}

// TestNodeClockTimerIgnoresJumps checks that a timer fires at the first
// virtual time at which its duration of elapsed time passed, whatever jumps
// the wall clock makes before it fires.
func TestNodeClockTimerIgnoresJumps(t *testing.T) {
	for _, drift := range []int64{-100, -7, 0, 13, 100} {
		for _, jumps := range [][]time.Duration{nil, {-time.Hour}, {time.Hour}, {-24 * time.Hour, 48 * time.Hour}} {
			s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10, Mode: sim.PCT})
			c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: drift, Offset: -3 * time.Millisecond, Actor: sim.TickActor(1)})
			runTo(s, 1234567)
			start := c.Elapsed()
			const d = 10*time.Second + 3
			tm := c.NewTimer(d)
			total := -3 * time.Millisecond
			for i, j := range jumps {
				total += j
				s.At(time.Duration(i+2)*time.Second, "test", func() { c.Jump(j) })
			}
			s.Run(100)
			var fired time.Time
			select {
			case fired = <-tm.C():
			default:
				t.Fatalf("drift %d, jumps %v: the timer did not fire", drift, jumps)
			}
			at := s.Now()
			if refElapsed(at, drift) < start+d || refElapsed(at-1, drift) >= start+d {
				t.Fatalf("drift %d, jumps %v: the timer fired at %d, with elapsed %d; want the first time of elapsed %d",
					drift, jumps, at, refElapsed(at, drift), start+d)
			}
			if want := epoch.Add(refElapsed(at, drift) + total); !fired.Equal(want) {
				t.Fatalf("drift %d, jumps %v: the timer gave %s; want %s", drift, jumps, fired, want)
			}
		}
	}
}

func TestNodeClockTimerStopAndZero(t *testing.T) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10})
	c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, Actor: sim.TickActor(1)})
	tm := c.NewTimer(time.Second)
	if !tm.Stop() || tm.Stop() {
		t.Fatal("Stop did not stop the timer once")
	}
	if s.Run(10) != 0 || len(tm.C()) != 0 {
		t.Fatal("a stopped timer fired")
	}
	zero := c.NewTimer(0)
	if len(zero.C()) != 1 || zero.Stop() {
		t.Fatal("a timer of no duration did not fire at once")
	}
}

// TestNodeClockTimerFiresAtFirstInstant checks the virtual time of timers
// over many durations, including those at which a slow clock stands still
// for a nanosecond of virtual time just before the deadline.
func TestNodeClockTimerFiresAtFirstInstant(t *testing.T) {
	r := sim.Stream(6, "test/timer")
	ds := []time.Duration{1, 2, 999_900, 1_999_800, 9_999}
	for range 300 {
		ds = append(ds, 1+time.Duration(r.Int64N(int64(time.Hour))))
	}
	for _, drift := range []int64{-100, -63, -1, 0, 1, 100} {
		for _, d := range ds {
			s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 1})
			c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: drift})
			tm := c.NewTimer(d)
			s.Run(1)
			at := s.Now()
			if len(tm.C()) != 1 || refElapsed(at, drift) < d || at > 0 && refElapsed(at-1, drift) >= d {
				t.Fatalf("drift %d: a timer of %d fired at %d; want the first virtual time of elapsed %d", drift, d, at, d)
			}
		}
	}
}

// TestNodeClockTimerOfLargestDuration checks a timer of the largest
// duration: a fast clock reaches its time before the last virtual time, and
// it fires at the first instant, without overflow. On other clocks it never
// fires, and Stop stops it once.
func TestNodeClockTimerOfLargestDuration(t *testing.T) {
	for _, drift := range []int64{-100, 0, 100} {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10})
		c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: drift})
		runTo(s, 1)
		tm := c.NewTimer(math.MaxInt64)
		s.Run(10)
		if drift <= 0 {
			if len(tm.C()) != 0 {
				t.Fatalf("drift %d: a timer beyond the last virtual time fired", drift)
			}
			if !tm.Stop() || tm.Stop() {
				t.Fatalf("drift %d: Stop did not stop the timer once", drift)
			}
			continue
		}
		at := s.Now()
		want := new(big.Int).Add(big.NewInt(1), big.NewInt(math.MaxInt64))
		if len(tm.C()) != 1 || bigElapsed(at, drift).Cmp(want) < 0 || bigElapsed(at-1, drift).Cmp(want) >= 0 {
			t.Fatalf("drift %d: the timer fired at %d; want the first time of elapsed %s", drift, at, want)
		}
	}
}

// bigElapsed is refElapsed without the limit of 64 bits.
func bigElapsed(t time.Duration, drift int64) *big.Int {
	p := new(big.Int).Mul(big.NewInt(int64(t)), big.NewInt(drift))
	p.Quo(p, big.NewInt(1_000_000))
	return p.Add(p, big.NewInt(int64(t)))
}

func TestNodeClockJumpDoesNotWrap(t *testing.T) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10})
	c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, Offset: sim.MaxOffset})
	runTo(s, time.Hour)
	before := c.WallNow()
	c.Jump(math.MaxInt64)
	if after := c.WallNow(); !after.After(before) || after.Time().Sub(before.Time()) != math.MaxInt64 {
		t.Fatalf("a jump of the largest duration moved the clock from %s to %s", before.Time(), after.Time())
	}
	c.Jump(math.MinInt64)
	if after := c.WallNow(); !after.Before(before) {
		t.Fatalf("a jump back of the largest duration moved the clock from %s to %s", before.Time(), after.Time())
	}
}

func TestNodeClockMonoFollowsElapsedAndIgnoresJump(t *testing.T) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10})
	c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: 0})
	m0 := c.MonoNow()
	if m0.IsZero() {
		t.Fatal("MonoNow() at elapsed 0 reported IsZero() == true")
	}
	c.Jump(24 * time.Hour)
	if got := c.MonoNow().Sub(m0); got != 0 {
		t.Fatalf("Jump moved MonoNow() by %s, want 0", got)
	}
	runTo(s, time.Minute)
	if got := c.MonoNow().Sub(m0); got != time.Minute {
		t.Fatalf("MonoNow() moved by %s after 1m elapsed, want 1m", got)
	}
	c.Jump(-48 * time.Hour)
	if got := c.MonoNow().Sub(m0); got != time.Minute {
		t.Fatalf("backward Jump moved MonoNow() to %s, want 1m", got)
	}
}
