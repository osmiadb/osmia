package sim

import (
	"fmt"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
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
	drift int64
	actor ActorID

	mu sync.Mutex
	// wall is the wall clock at elapsed time 0: Epoch plus the offset, plus
	// the jumps.
	wall time.Time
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
	return &NodeClock{s: s, drift: cfg.DriftPPM, actor: cfg.Actor, wall: cfg.Epoch.Round(0).Add(cfg.Offset)}
}

// WallNow returns the wall clock of the node in UTC without a monotonic
// reading.
func (c *NodeClock) WallNow() clock.Wall {
	e := c.Elapsed()
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall.Add(e))
}

// MonoNow returns the elapsed time of the node since virtual time 0 as a
// non-zero monotonic reading. Jump does not move it.
func (c *NodeClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(c.Elapsed()) }

// Elapsed returns the elapsed time of the node since virtual time 0.
func (c *NodeClock) Elapsed() time.Duration { return time.Duration(c.elapsed(uint64(c.s.Now()))) }

// Jump moves the wall clock of the node by d, back when d is negative.
func (c *NodeClock) Jump(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(d)
}

// NewTimer returns a timer that fires once d of elapsed time of the node
// passed, at the first virtual time at which it passed. Its channel gets the
// wall clock of the node at that time. A timer whose d is not positive has
// fired. A timer whose time comes after the last virtual time of the
// Scheduler never fires.
func (c *NodeClock) NewTimer(d time.Duration) clock.Timer {
	tm := &nodeTimer{c: make(chan time.Time, 1)}
	if d <= 0 {
		tm.c <- c.WallNow().Time()
		return tm
	}
	e, carry := bits.Add64(c.elapsed(uint64(c.s.Now())), uint64(d), 0)
	if carry != 0 || e > c.elapsed(math.MaxInt64) {
		tm.never = true
		return tm
	}
	tm.e = c.s.At(time.Duration(c.virtualAt(e)), c.actor, func() { tm.c <- c.WallNow().Time() })
	return tm
}

// elapsed returns the elapsed time of the node at virtual time t, which is
// at most math.MaxInt64, so the result fits in 64 bits.
func (c *NodeClock) elapsed(t uint64) uint64 {
	if c.drift >= 0 {
		return t + mulDiv(t, uint64(c.drift), ppm)
	}
	return t - mulDiv(t, uint64(-c.drift), ppm)
}

// virtualAt returns the first virtual time at which the elapsed time of
// the node reaches e, which is at most the elapsed time at math.MaxInt64.
// The elapsed time does not decrease, and moves by at most 2 in one
// nanosecond of virtual time, so the estimate from the drift is off by at
// most a few nanoseconds.
func (c *NodeClock) virtualAt(e uint64) uint64 {
	t := mulDiv(e, ppm, uint64(ppm+c.drift))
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
	// e is the event of the timer, or nil when the timer fired at once or
	// never fires.
	e *Event
	// never is whether the timer never fires, and stopped whether Stop
	// stopped such a timer.
	never   bool
	stopped atomic.Bool
}

func (tm *nodeTimer) C() <-chan time.Time { return tm.c }

func (tm *nodeTimer) Stop() bool {
	if tm.e != nil {
		return tm.e.Cancel()
	}
	return tm.never && !tm.stopped.Swap(true)
}
