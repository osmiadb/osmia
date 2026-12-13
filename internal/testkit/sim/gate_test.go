package sim_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/sim"
)

var faultMenu = []sim.ClassSpec{
	{Class: "cut", RatePPM: 300_000, MeanInterval: 50 * time.Millisecond},
	{Class: "jump", RatePPM: 200_000, MeanInterval: 80 * time.Millisecond},
	{Class: "crash", RatePPM: 100_000, MeanInterval: 200 * time.Millisecond},
}

// allOn is faultMenu with every class enabled.
func allOn() sim.SwarmSpec {
	spec := sim.SwarmSpec{Classes: slices.Clone(faultMenu)}
	for i := range spec.Classes {
		spec.Classes[i].Enabled = true
	}
	return spec
}

// gateRun records the decisions of a fixed sequence of calls on g: each
// round makes one candidate of each class and one arrival of each class.
func gateRun(g *sim.Gate) []string {
	var out []string
	at := map[sim.FaultClass]time.Duration{}
	for range 300 {
		for _, c := range faultMenu {
			turn, fire := g.Try(c.Class)
			out = append(out, string(c.Class)+" try "+turn.String()+" "+fmtBool(fire))
			a, ok := g.NextArrival(c.Class, at[c.Class])
			if ok {
				at[c.Class] = a.At
				out = append(out, string(c.Class)+" at "+a.At.String()+" "+a.Turn.String()+" "+fmtBool(a.Fire))
			}
		}
	}
	return out
}

func fmtBool(b bool) string {
	if b {
		return "fire"
	}
	return "hold"
}

func TestGateDisableKeepsOtherDraws(t *testing.T) {
	const seed = 9
	base := gateRun(sim.NewGate(seed, allOn()))
	fired := sim.NewGate(seed, allOn())
	gateRun(fired)
	turns := fired.Fired()
	if len(turns) < 50 {
		t.Fatalf("the run fired %d faults; the test needs more", len(turns))
	}
	for _, off := range []sim.Turn{turns[0], turns[len(turns)/2], turns[len(turns)-1]} {
		g := sim.NewGate(seed, allOn())
		g.Disable(off)
		got := gateRun(g)
		if len(got) != len(base) {
			t.Fatalf("disabling %s made %d decisions; want %d", off, len(got), len(base))
		}
		changed := 0
		for i := range base {
			if got[i] == base[i] {
				continue
			}
			changed++
			if got[i] != replaceFire(base[i]) || !strings.Contains(base[i], " "+off.String()+" ") {
				t.Fatalf("disabling %s changed decision %d from %q to %q", off, i, base[i], got[i])
			}
		}
		if changed != 1 {
			t.Fatalf("disabling %s changed %d decisions; want 1", off, changed)
		}
		if slices.Contains(g.Fired(), off) {
			t.Fatalf("the disabled turn %s fired", off)
		}
	}
}

func replaceFire(s string) string { return s[:len(s)-len("fire")] + "hold" }

// TestGateClassesAreIndependent checks that the draws of one class do not
// depend on the calls of another class.
func TestGateClassesAreIndependent(t *testing.T) {
	solo := sim.NewGate(3, allOn())
	mixed := sim.NewGate(3, allOn())
	for i := range 500 {
		if i%3 == 0 {
			mixed.Try("jump")
			mixed.NextArrival("crash", time.Duration(i))
		}
		t1, f1 := solo.Try("cut")
		t2, f2 := mixed.Try("cut")
		if t1 != t2 || f1 != f2 {
			t.Fatalf("candidate %d of cut: alone %v %v, beside other classes %v %v", i, t1, f1, t2, f2)
		}
	}
}

func TestSwarmIsStableAndVaries(t *testing.T) {
	enabled := 0
	for seed := range uint64(200) {
		a := sim.Swarm(seed, faultMenu)
		if b := sim.Swarm(seed, faultMenu); !slices.Equal(a.Classes, b.Classes) {
			t.Fatalf("seed %d: two swarms differ: %v and %v", seed, a, b)
		}
		// A class draws from its own stream, so a menu of one class draws
		// the same for it.
		if one := sim.Swarm(seed, faultMenu[1:2]); one.Classes[0] != a.Classes[1] {
			t.Fatalf("seed %d: class %q is %v alone and %v in the menu", seed, faultMenu[1].Class, one.Classes[0], a.Classes[1])
		}
		for i, c := range a.Classes {
			m := faultMenu[i]
			if c.RatePPM < 1 || c.RatePPM > m.RatePPM || c.MeanInterval < m.MeanInterval || c.MeanInterval > 4*m.MeanInterval {
				t.Fatalf("seed %d: class %v is out of the range of %v", seed, c, m)
			}
			if c.Enabled {
				enabled++
			}
		}
	}
	if total := 200 * len(faultMenu); enabled < total*2/5 || enabled > total*3/5 {
		t.Errorf("%d of %d classes enabled; want about half", enabled, 200*len(faultMenu))
	}
}

func TestGateHoldsDisabledClass(t *testing.T) {
	spec := allOn()
	spec.Classes[0].Enabled = false
	g := sim.NewGate(1, spec)
	for range 100 {
		if turn, fire := g.Try("cut"); fire || turn != (sim.Turn{}) {
			t.Fatalf("a class that is not enabled gave %v %v", turn, fire)
		}
	}
	if _, ok := g.NextArrival("cut", 0); ok {
		t.Fatal("a class that is not enabled scheduled a fault")
	}
}
