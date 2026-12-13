package sim

import (
	"fmt"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// MaxDriftPPM is the largest drift of a NodeClock, in parts per million.
const MaxDriftPPM = 100

// MaxOffset is the largest offset of a NodeClock at virtual time 0.
const MaxOffset = 10 * time.Millisecond

// ClockConfig configures a NodeClock.
type ClockConfig struct {
	// Epoch is the time of the true clock at virtual time 0.
	Epoch time.Time
	// DriftPPM is the rate, in parts per million, at which the clock runs
	// fast (positive) or slow (negative) against virtual time. It is from
	// -MaxDriftPPM to MaxDriftPPM.
	DriftPPM int64
	// Offset is the difference of the wall clock of the node from Epoch at
	// virtual time 0. It is from -MaxOffset to MaxOffset.
	Offset time.Duration
	// Actor is the actor on which the timers of the clock fire.
	Actor ActorID
}

// DrawClock draws the drift and the offset of the clock of node for seed,
// from a stream of the node, and returns its config. Its timers fire on the
// TickActor of the node.
func DrawClock(seed uint64, node NodeID, epoch time.Time) ClockConfig {
	r := Stream(seed, fmt.Sprintf("clock/%d", node))
	return ClockConfig{
		Epoch:    epoch,
		DriftPPM: r.Int64N(2*MaxDriftPPM+1) - MaxDriftPPM,
		Offset:   time.Duration(r.Int64N(2*int64(MaxOffset)+1)) - MaxOffset,
		Actor:    TickActor(node),
	}
}

// NodeClock is the clock of one node. Its elapsed time runs from virtual
// time 0 at the drift of its config:
//
//	elapsed(t) = t + t*DriftPPM/1e6, the product rounded down in magnitude
//
// computed on 128 bits. Its wall clock is Epoch plus the offset, plus the
// elapsed time, plus the jumps of Jump, so a jump moves the wall clock and
// not the elapsed time. Its timers wait for elapsed time, so a jump of the
// wall clock, back or forward, neither delays nor hastens them.
//
// The methods are safe for concurrent use.
type NodeClock struct {
	s     *Scheduler
	epoch time.Time
	drift int64
	actor ActorID

	mu sync.Mutex
	// step is the offset plus the total of the jumps.
	step time.Duration
}

var _ clock.Timers = (*NodeClock)(nil)

// NewNodeClock returns the clock of a node on the virtual time of s. It
// panics when the drift or the offset of cfg is out of its range.
func NewNodeClock(s *Scheduler, cfg ClockConfig) *NodeClock {
	if cfg.DriftPPM < -MaxDriftPPM || cfg.DriftPPM > MaxDriftPPM {
		panic(fmt.Sprintf("sim: the clock drift is %d ppm; it must be from -%d to %d", cfg.DriftPPM, MaxDriftPPM, MaxDriftPPM))
	}
	if cfg.Offset < -MaxOffset || cfg.Offset > MaxOffset {
		panic(fmt.Sprintf("sim: the clock offset is %s; it must be from -%s to %s", cfg.Offset, MaxOffset, MaxOffset))
	}
	return &NodeClock{s: s, epoch: cfg.Epoch.Round(0), drift: cfg.DriftPPM, actor: cfg.Actor, step: cfg.Offset}
}

// Now returns the wall clock of the node. It holds no monotonic clock
// reading.
func (c *NodeClock) Now() time.Time {
	e := c.Elapsed()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch.Add(e + c.step)
}

// Elapsed returns the elapsed time of the node since virtual time 0.
func (c *NodeClock) Elapsed() time.Duration { return c.elapsed(c.s.Now()) }

// Jump moves the wall clock of the node by d, back when d is negative.
func (c *NodeClock) Jump(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.step += d
}

// NewTimer returns a timer that fires once d of elapsed time of the node
// passed, at the first virtual time at which it passed. Its channel gets the
// wall clock of the node at that time. A timer whose d is not positive has
// fired.
func (c *NodeClock) NewTimer(d time.Duration) clock.Timer {
	tm := &nodeTimer{c: make(chan time.Time, 1)}
	now := c.s.Now()
	if d <= 0 {
		tm.c <- c.Now()
		return tm
	}
	at := c.virtualAt(c.elapsed(now) + d)
	tm.e = c.s.At(at, c.actor, func() { tm.c <- c.Now() })
	return tm
}

// elapsed returns the elapsed time of the node at virtual time t, which is
// not negative.
func (c *NodeClock) elapsed(t time.Duration) time.Duration {
	if c.drift >= 0 {
		return t + time.Duration(mulDiv(uint64(t), uint64(c.drift), ppm))
	}
	return t - time.Duration(mulDiv(uint64(t), uint64(-c.drift), ppm))
}

// virtualAt returns the first virtual time at which the elapsed time of
// the node reaches e. The elapsed time does not decrease, and moves by at
// most 2 in one nanosecond of virtual time, so the estimate from the drift
// is off by at most a few nanoseconds.
func (c *NodeClock) virtualAt(e time.Duration) time.Duration {
	t := time.Duration(mulDiv(uint64(e), ppm, uint64(ppm+c.drift)))
	for c.elapsed(t) < e {
		t++
	}
	for t > 0 && c.elapsed(t-1) >= e {
		t--
	}
	return t
}

type nodeTimer struct {
	c chan time.Time
	e *Event
}

func (tm *nodeTimer) C() <-chan time.Time { return tm.c }

func (tm *nodeTimer) Stop() bool { return tm.e != nil && tm.e.Cancel() }
