package sim

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// FaultClass names a kind of fault, such as a cut of a link or a jump of a
// clock.
type FaultClass string

// Turn names one fault of a run: the Nth fault of its class that the Gate
// let fire or disabled, counting from 1. A Turn names the same fault in each
// run of the same seed, also in a run that disables other Turns.
type Turn struct {
	Class FaultClass
	N     uint64
}

func (t Turn) String() string { return fmt.Sprintf("%s#%d", t.Class, t.N) }

// ClassSpec is how often a class of faults happens in a run.
type ClassSpec struct {
	Class FaultClass
	// Enabled is whether the run injects faults of the class.
	Enabled bool
	// RatePPM is the chance, in parts per million, that a candidate fault
	// of the class fires at Gate.Try.
	RatePPM uint32
	// MeanInterval is the mean virtual time between two faults of the class
	// that Gate.NextArrival schedules.
	MeanInterval time.Duration
}

// SwarmSpec is the set of the classes of faults of a run. Each run of a
// sweep injects a different part of the classes, so a fault that one class
// hides behind another still shows in some runs.
type SwarmSpec struct {
	Classes []ClassSpec
}

// Swarm draws a SwarmSpec for seed from menu. Each class of menu is enabled
// with the chance of one half. The rate of an enabled class is drawn from 1
// to the rate in menu, and its mean interval from the interval in menu to
// four times it: the menu gives the most frequent faults. Each class draws
// from a stream of its own name, so adding a class to menu changes no other
// class. Swarm panics when a class appears twice in menu, or when its
// interval is not positive.
func Swarm(seed uint64, menu []ClassSpec) SwarmSpec {
	seen := make(map[FaultClass]bool, len(menu))
	out := SwarmSpec{Classes: make([]ClassSpec, 0, len(menu))}
	for _, m := range menu {
		if seen[m.Class] {
			panic(fmt.Sprintf("sim: fault class %q appears twice in the swarm menu", m.Class))
		}
		seen[m.Class] = true
		if m.MeanInterval <= 0 {
			panic(fmt.Sprintf("sim: fault class %q has the mean interval %s; it must be positive", m.Class, m.MeanInterval))
		}
		r := Stream(seed, "swarm/"+string(m.Class))
		c := ClassSpec{Class: m.Class, Enabled: r.IntN(2) == 1}
		c.RatePPM = 1 + r.Uint32N(max(m.RatePPM, 1))
		c.MeanInterval = m.MeanInterval + time.Duration(r.Int64N(3*int64(m.MeanInterval)+1))
		out.Classes = append(out.Classes, c)
	}
	return out
}

// Gate decides the faults of a run. Each class draws from its own streams,
// and a decision draws the same numbers whatever it decides, so disabling a
// Turn changes the draws of no fault: the run is the same except for the
// disabled faults. The methods of a Gate are safe for concurrent use.
type Gate struct {
	mu       sync.Mutex
	classes  map[FaultClass]*gateClass
	disabled map[Turn]bool
	fired    []Turn
}

type gateClass struct {
	spec ClassSpec
	// draws decides the candidates of Try, and arrivals draws the intervals
	// of NextArrival.
	draws, arrivals *rand.Rand
	// turn is the number of the last Turn of the class.
	turn uint64
}

// NewGate returns the Gate of the classes of spec for seed. It panics when
// a class appears twice in spec.
func NewGate(seed uint64, spec SwarmSpec) *Gate {
	g := &Gate{classes: make(map[FaultClass]*gateClass, len(spec.Classes)), disabled: map[Turn]bool{}}
	for _, c := range spec.Classes {
		if g.classes[c.Class] != nil {
			panic(fmt.Sprintf("sim: fault class %q appears twice in the swarm spec", c.Class))
		}
		g.classes[c.Class] = &gateClass{
			spec:     c,
			draws:    Stream(seed, "gate/"+string(c.Class)+"/draw"),
			arrivals: Stream(seed, "gate/"+string(c.Class)+"/arrival"),
		}
	}
	return g
}

// Disable keeps the fault of t from firing. The fault still takes its Turn.
func (g *Gate) Disable(t Turn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.disabled[t] = true
}

// Try decides one candidate fault of class. A candidate of an enabled class
// fires with the rate of the class, and then takes the next Turn of the
// class. Try reports the Turn, and whether the fault fires: a fault whose
// Turn is disabled does not fire. A candidate that does not take a Turn
// gives the zero Turn. Try panics for a class that is not in the spec.
func (g *Gate) Try(class FaultClass) (Turn, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c := g.class(class)
	if !c.spec.Enabled || !hit(c.draws, c.spec.RatePPM) {
		return Turn{}, false
	}
	return g.takeLocked(c)
}

// Arrival is a fault that the Gate scheduled on virtual time.
type Arrival struct {
	At   time.Duration
	Turn Turn
	// Fire is whether the fault fires. It is false when its Turn is
	// disabled.
	Fire bool
}

// NextArrival schedules the next fault of class after the virtual time
// after. The interval is drawn from 1 to twice the mean interval of the
// class, and the fault takes the next Turn of the class. NextArrival
// reports false for a class that is not enabled, and panics for a class
// that is not in the spec.
func (g *Gate) NextArrival(class FaultClass, after time.Duration) (Arrival, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c := g.class(class)
	if !c.spec.Enabled {
		return Arrival{}, false
	}
	at := after + 1 + time.Duration(c.arrivals.Int64N(2*int64(c.spec.MeanInterval)))
	t, fire := g.takeLocked(c)
	return Arrival{At: at, Turn: t, Fire: fire}, true
}

// Fired returns the Turns of the faults that fired, in the order in which
// they fired. A test that shrinks a run disables them one at a time.
func (g *Gate) Fired() []Turn {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]Turn(nil), g.fired...)
}

func (g *Gate) class(class FaultClass) *gateClass {
	c := g.classes[class]
	if c == nil {
		panic(fmt.Sprintf("sim: fault class %q is not in the swarm spec", class))
	}
	return c
}

func (g *Gate) takeLocked(c *gateClass) (Turn, bool) {
	c.turn++
	t := Turn{Class: c.spec.Class, N: c.turn}
	if g.disabled[t] {
		return t, false
	}
	g.fired = append(g.fired, t)
	return t, true
}
