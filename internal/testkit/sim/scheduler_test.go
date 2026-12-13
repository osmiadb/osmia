package sim_test

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/sim"
)

func TestSchedulerChoosesModeAndDepthFromSeed(t *testing.T) {
	count := map[sim.Mode]int{}
	depths := map[int]int{}
	for seed := range uint64(400) {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 100})
		if again := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 100}); again.Mode() != s.Mode() || again.Depth() != s.Depth() {
			t.Fatalf("seed %d: two schedulers chose %v/%d and %v/%d", seed, s.Mode(), s.Depth(), again.Mode(), again.Depth())
		}
		count[s.Mode()]++
		depths[s.Depth()]++
	}
	if count[sim.Uniform]+count[sim.PCT] != 400 || count[sim.Uniform] < 160 || count[sim.PCT] < 160 {
		t.Errorf("modes over 400 seeds: %v; want about half each", count)
	}
	if depths[1]+depths[2] != 400 || depths[1] < 160 || depths[2] < 160 {
		t.Errorf("depths over 400 seeds: %v; want about half each of 1 and 2", depths)
	}
}

func TestSchedulerJumpsToNextEvent(t *testing.T) {
	for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10, Mode: mode})
		var ran []time.Duration
		for _, at := range []time.Duration{time.Hour, time.Hour, 24 * time.Hour} {
			s.At(at, sim.ClientActor(0), func() { ran = append(ran, s.Now()) })
		}
		if !s.Step() || s.Now() != time.Hour || s.Steps() != 1 {
			t.Fatalf("%v: after one step the time is %s and the steps %d; want 1h and 1", mode, s.Now(), s.Steps())
		}
		if n := s.Run(10); n != 2 || s.Pending() {
			t.Fatalf("%v: Run ran %d steps, pending %v; want 2 and none", mode, n, s.Pending())
		}
		if want := []time.Duration{time.Hour, time.Hour, 24 * time.Hour}; !equalDurations(ran, want) {
			t.Fatalf("%v: events ran at %v; want %v", mode, ran, want)
		}
		if s.Step() {
			t.Fatalf("%v: an empty scheduler ran a step", mode)
		}
	}
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestSchedulerKeepsActorOrder checks that the events of one actor run in
// the order of their time, and of their scheduling at one time, whatever
// the other actors do.
func TestSchedulerKeepsActorOrder(t *testing.T) {
	for seed := range uint64(50) {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 200})
		r := sim.Stream(seed, "test/order")
		type key struct {
			at time.Duration
			n  int
		}
		last := map[sim.ActorID]key{}
		ran := 0
		for i := range 200 {
			id := sim.ClientActor(r.IntN(4))
			k := key{at: time.Duration(r.IntN(5)) * time.Millisecond, n: i}
			s.At(k.at, id, func() {
				ran++
				if p, ok := last[id]; ok && (k.at < p.at || k.at == p.at && k.n < p.n) {
					t.Errorf("seed %d: event %v of %s ran after event %v", seed, k, id, p)
				}
				last[id] = k
			})
		}
		if s.Run(1000); ran != 200 {
			t.Fatalf("seed %d: %d of 200 events ran", seed, ran)
		}
	}
}

func TestSchedulerCancel(t *testing.T) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 10, Mode: sim.PCT})
	ran := 0
	due := s.At(0, sim.ClientActor(0), func() { ran++ })
	later := s.At(time.Second, sim.ClientActor(1), func() { ran++ })
	keep := s.At(time.Second, sim.ClientActor(0), func() { ran += 10 })
	if !due.Cancel() || !later.Cancel() || due.Cancel() {
		t.Fatal("Cancel did not report one cancel of each event")
	}
	if n := s.Run(10); n != 1 || ran != 10 {
		t.Fatalf("ran %d steps with total %d; want only the kept event", n, ran)
	}
	if keep.Cancel() {
		t.Fatal("Cancel canceled an event that ran")
	}
}

// race runs two actors of 50 steps each at one time, and reports whether
// the first step of b ran while a had run from 20 to 29 steps: a race that
// needs a to stop in the middle of its steps.
func race(seed uint64, mode sim.Mode) bool {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 100, Mode: mode})
	aSteps, hit := 0, false
	var stepA, stepB func(int)
	stepA = func(i int) {
		aSteps++
		if i < 49 {
			s.At(0, "a", func() { stepA(i + 1) })
		}
	}
	stepB = func(i int) {
		if i == 0 {
			hit = aSteps >= 20 && aSteps < 30
		}
		if i < 49 {
			s.At(0, "b", func() { stepB(i + 1) })
		}
	}
	s.At(0, "a", func() { stepA(0) })
	s.At(0, "b", func() { stepB(0) })
	s.Run(1000)
	return hit
}

func TestPCTFindsRaceThatUniformMisses(t *testing.T) {
	const seeds = 500
	hits := map[sim.Mode]int{}
	for seed := range uint64(seeds) {
		for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
			if race(seed, mode) {
				hits[mode]++
			}
		}
	}
	// A PCT run hits when a has the higher priority (one half) and a drop
	// falls on one of its 10 steps of the 100 of the budget: about 5% for
	// one drop, and more for two. A uniform run hits when b waits for 20
	// picks in a row: about 1 in a million.
	if hits[sim.PCT] < seeds/25 {
		t.Errorf("PCT found the race in %d of %d seeds; want at least %d", hits[sim.PCT], seeds, seeds/25)
	}
	if hits[sim.Uniform] > 0 {
		t.Errorf("uniform found the race in %d of %d seeds; want none", hits[sim.Uniform], seeds)
	}
}

// TestPCTRescuesPoller checks that a PCT Scheduler drops the priority of an
// actor that polls while another actor is runnable, after 100
// steps in a row.
func TestPCTRescuesPoller(t *testing.T) {
	atLimit := 0
	for seed := range uint64(200) {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 1_000_000, Mode: sim.PCT})
		set, polls := false, 0
		var poll func()
		poll = func() {
			if set {
				return
			}
			polls++
			s.At(0, "poller", poll)
		}
		s.At(0, "poller", poll)
		s.At(0, "writer", func() { set = true })
		s.Run(10_000)
		if !set {
			t.Fatalf("seed %d: the writer never ran", seed)
		}
		if polls > 100 {
			t.Fatalf("seed %d: the poller ran %d times before the writer; want at most 100", seed, polls)
		}
		if polls == 100 {
			atLimit++
		}
	}
	// The poller has the higher priority in about half the seeds, and only
	// the starvation limit stops it there.
	if atLimit < 60 {
		t.Errorf("the starvation limit stopped the poller in %d of 200 seeds; want about half", atLimit)
	}
}

// TestPCTDepthTwoDropsTwice checks that a PCT Scheduler of depth 2 drops
// priorities at two distinct steps: three actors that stay runnable switch
// exactly twice in a run longer than the budget.
func TestPCTDepthTwoDropsTwice(t *testing.T) {
	for seed := range uint64(300) {
		s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 10, Mode: sim.PCT, Depth: 2})
		var picks []sim.ActorID
		for i := range 3 {
			id := sim.ClientActor(i)
			var step func()
			step = func() {
				picks = append(picks, id)
				s.At(0, id, step)
			}
			s.At(0, id, step)
		}
		s.Run(20)
		switches := 0
		for i := 1; i < len(picks); i++ {
			if picks[i] != picks[i-1] {
				switches++
			}
		}
		if switches != 2 {
			t.Fatalf("seed %d: the picked actor switched %d times in %v; want 2", seed, switches, picks)
		}
	}
}

// TestSchedulerIgnoresRegistrationOrder checks that the order in which
// actors first schedule events changes no step.
func TestSchedulerIgnoresRegistrationOrder(t *testing.T) {
	for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
		for seed := range uint64(50) {
			run := func(order []int) []sim.ActorID {
				s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 50, Mode: mode})
				var picks []sim.ActorID
				for _, i := range order {
					id := sim.ClientActor(i)
					for k := range 5 {
						at := time.Duration(k%2) * time.Millisecond
						s.At(at, id, func() { picks = append(picks, id) })
					}
				}
				s.Run(100)
				return picks
			}
			a, b := run([]int{0, 1, 2, 3}), run([]int{3, 1, 0, 2})
			if !slices.Equal(a, b) {
				t.Fatalf("%v seed %d: the order of registration changed the steps:\n%v\n%v", mode, seed, a, b)
			}
		}
	}
}
