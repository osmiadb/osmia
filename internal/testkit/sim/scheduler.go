package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/heapx"
)

// Mode is how a Scheduler picks the actor of the next step.
type Mode uint8

const (
	// Uniform picks one of the runnable actors at random, each with the
	// same chance.
	Uniform Mode = iota + 1
	// PCT picks the runnable actor of the highest priority. Each actor gets
	// a random priority from the seed and its name, and the priority of the
	// picked actor drops to the lowest at a few steps chosen at random. Such
	// runs find a race that needs one actor to stop at a certain step, which
	// a Uniform run almost never makes.
	PCT
)

func (m Mode) String() string {
	switch m {
	case Uniform:
		return "uniform"
	case PCT:
		return "pct"
	}
	return fmt.Sprintf("Mode(%d)", uint8(m))
}

// StarvationLimit is the number of steps in a row after which a PCT
// Scheduler drops the priority of an actor that it picked each time while
// other actors were runnable. An actor that polls, such as a loop that waits
// for another actor, would run alone forever without it.
const StarvationLimit = 100

// NodeID names a node of a simulation.
type NodeID int

// ActorID names an actor: a source of events that run in their order. A
// PCT Scheduler gives each actor its own priority, so the actors are small:
// one direction of a link, the disk of a node, the ticks of a node, or one
// client.
type ActorID string

// LinkActor is the actor of the messages from one node to another.
func LinkActor(from, to NodeID) ActorID { return ActorID(fmt.Sprintf("link/%d->%d", from, to)) }

// DiskActor is the actor of the disk of a node.
func DiskActor(n NodeID) ActorID { return ActorID(fmt.Sprintf("disk/%d", n)) }

// TickActor is the actor of the ticks and timers of a node.
func TickActor(n NodeID) ActorID { return ActorID(fmt.Sprintf("tick/%d", n)) }

// ClientActor is the actor of one client.
func ClientActor(i int) ActorID { return ActorID(fmt.Sprintf("client/%d", i)) }

// SchedulerConfig configures a Scheduler.
type SchedulerConfig struct {
	Seed uint64
	// Budget is the number of steps that the run expects to take. A PCT
	// Scheduler chooses the steps at which priorities drop from 1 to
	// Budget. It must be positive. A run may take more steps.
	Budget int
	// Mode is the mode of the Scheduler. When it is zero, the seed chooses
	// Uniform or PCT, each with the chance of one half.
	Mode Mode
	// Depth is the number of steps at which a PCT Scheduler drops a
	// priority: 1 or 2. When it is zero, the seed chooses it.
	Depth int
}

// Scheduler runs events on virtual time, one step at a time. Virtual time
// starts at 0. A step runs the first event of one actor whose events are
// due: their time is not after the current time. When no event is due,
// the step first moves the time to the earliest event. The runs of the
// same config and the same calls are the same.
//
// The methods are safe for concurrent use. Step runs the event on its own
// goroutine, without a lock held, so the event may call the Scheduler.
type Scheduler struct {
	mu sync.Mutex

	mode  Mode
	depth int
	// drops are the steps after which a PCT Scheduler drops the priority of
	// the picked actor.
	drops []uint64
	seed  uint64
	// pick draws the actors of Uniform steps.
	pick *rand.Rand

	now   time.Duration
	steps uint64

	// future holds the events that are not due, with the earliest first.
	future heapx.Heap[*Event]
	actors map[ActorID]*actor
	// runnable holds the actors that have a due event: a byName for
	// Uniform, and a byPriority for PCT.
	runnable runQueue

	// last is the actor of the last step, and streak the number of steps
	// in a row that picked it while other actors were runnable.
	last   *actor
	streak int
	// floor is the priority that the next dropped actor gets: below every
	// priority given before.
	floor int64
}

type actor struct {
	id ActorID
	// ready holds the due events of the actor in their order, from head.
	// A canceled event stays until a step passes it.
	ready []*Event
	head  int
	// live is the number of the due events that are not canceled.
	live int
	// prio is the PCT priority. It starts at a number drawn from the seed
	// and the name of the actor.
	prio int64
	// seq is the number of the events scheduled on the actor.
	seq uint64
	// index is the place of the actor in runnable, or -1.
	index int
}

type eventState uint8

const (
	pending eventState = iota
	due
	done
)

// Event is an event that a Scheduler runs once.
type Event struct {
	s     *Scheduler
	at    time.Duration
	seq   uint64
	actor *actor
	fn    func()
	state eventState
	// index is the place of the event in future while it is pending.
	index int
}

// At returns the virtual time of the event.
func (e *Event) At() time.Duration { return e.at }

// Cancel keeps the event from running, and reports whether it did: it
// reports false when the event ran or was canceled.
func (e *Event) Cancel() bool {
	s := e.s
	s.mu.Lock()
	defer s.mu.Unlock()
	switch e.state {
	case pending:
		s.future.Remove(e.index)
	case due:
		a := e.actor
		a.live--
		if a.live == 0 {
			s.idleLocked(a)
		}
	case done:
		return false
	}
	e.state = done
	return true
}

// NewScheduler returns a Scheduler for cfg. It panics when the budget is
// not positive, or the mode or the depth is not valid.
func NewScheduler(cfg SchedulerConfig) *Scheduler {
	if cfg.Budget <= 0 {
		panic(fmt.Sprintf("sim: the scheduler budget is %d; it must be positive", cfg.Budget))
	}
	s := &Scheduler{
		mode:   cfg.Mode,
		depth:  cfg.Depth,
		seed:   cfg.Seed,
		pick:   Stream(cfg.Seed, "sched/pick"),
		actors: map[ActorID]*actor{},
		future: heapx.NewIndexed(eventBefore, func(e *Event, i int) { e.index = i }),
	}
	setup := Stream(cfg.Seed, "sched/setup")
	modeDraw, depthDraw := setup.IntN(2), setup.IntN(2)
	switch s.mode {
	case 0:
		s.mode = Uniform + Mode(modeDraw)
	case Uniform, PCT:
	default:
		panic(fmt.Sprintf("sim: the scheduler mode is %d; it must be uniform or pct", cfg.Mode))
	}
	if s.mode == Uniform {
		s.runnable = &byName{}
	} else {
		s.runnable = newByPriority()
	}
	switch s.depth {
	case 0:
		s.depth = 1 + depthDraw
	case 1, 2:
	default:
		panic(fmt.Sprintf("sim: the scheduler depth is %d; it must be 1 or 2", cfg.Depth))
	}
	// The drop steps are distinct, drawn without replacement: the k-th draw
	// counts only the steps not drawn yet.
	for len(s.drops) < min(s.depth, cfg.Budget) {
		step := 1 + setup.Uint64N(uint64(cfg.Budget-len(s.drops)))
		for _, d := range s.drops {
			if d <= step {
				step++
			}
		}
		s.drops = append(s.drops, step)
		slices.Sort(s.drops)
	}
	return s
}

// Mode returns the mode of s.
func (s *Scheduler) Mode() Mode { return s.mode }

// Depth returns the number of steps at which a PCT Scheduler drops a
// priority.
func (s *Scheduler) Depth() int { return s.depth }

// Now returns the virtual time of s.
func (s *Scheduler) Now() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

// Steps returns the number of steps that s ran.
func (s *Scheduler) Steps() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.steps
}

// Pending reports whether s has an event to run.
func (s *Scheduler) Pending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runnable.len() > 0 || s.future.Len() > 0
}

// At schedules fn on actor at the virtual time at, and returns the event.
// An event whose time passed is due at once.
func (s *Scheduler) At(at time.Duration, actor ActorID, fn func()) *Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actorLocked(actor)
	a.seq++
	e := &Event{s: s, at: max(at, s.now), seq: a.seq, actor: a, fn: fn}
	if e.at <= s.now {
		s.dueLocked(e)
	} else {
		s.future.Push(e)
	}
	return e
}

// After schedules fn on actor after d of virtual time, and returns the
// event.
func (s *Scheduler) After(d time.Duration, actor ActorID, fn func()) *Event {
	s.mu.Lock()
	now := s.now
	s.mu.Unlock()
	return s.At(now+max(d, 0), actor, fn)
}

// Step runs one event, and reports false when s has no event to run.
func (s *Scheduler) Step() bool {
	s.mu.Lock()
	e := s.nextLocked()
	s.mu.Unlock()
	if e == nil {
		return false
	}
	e.fn()
	return true
}

// Run runs steps until s has no event or ran limit steps, and returns the
// number of steps that it ran.
func (s *Scheduler) Run(limit int) int {
	n := 0
	for n < limit && s.Step() {
		n++
	}
	return n
}

func (s *Scheduler) actorLocked(id ActorID) *actor {
	a := s.actors[id]
	if a == nil {
		a = &actor{id: id, index: -1, prio: 1 + Stream(s.seed, "sched/prio/"+string(id)).Int64N(1<<62)}
		s.actors[id] = a
	}
	return a
}

func (s *Scheduler) dueLocked(e *Event) {
	e.state = due
	a := e.actor
	a.ready = append(a.ready, e)
	a.live++
	if a.index < 0 {
		s.runnable.add(a)
	}
}

// nextLocked takes the event of the next step, or returns nil.
func (s *Scheduler) nextLocked() *Event {
	if s.runnable.len() == 0 {
		first, ok := s.future.Peek()
		if !ok {
			return nil
		}
		s.now = first.at
		for {
			e, ok := s.future.Peek()
			if !ok || e.at > s.now {
				break
			}
			s.future.Pop()
			s.dueLocked(e)
		}
	}
	a := s.runnable.pick(s.pick)
	s.steps++
	if s.mode == PCT {
		s.prioritizeLocked(a)
	}
	var e *Event
	for e == nil {
		if c := a.ready[a.head]; c.state == due {
			e = c
		}
		a.ready[a.head] = nil
		a.head++
	}
	e.state = done
	a.live--
	switch {
	case a.live == 0:
		s.idleLocked(a)
	case a.head >= 64 && 2*a.head >= len(a.ready):
		n := copy(a.ready, a.ready[a.head:])
		clear(a.ready[n:])
		a.ready, a.head = a.ready[:n], 0
	}
	return e
}

// idleLocked removes a, which has no due event left, from the runnable
// actors.
func (s *Scheduler) idleLocked(a *actor) {
	clear(a.ready[a.head:])
	a.ready, a.head = a.ready[:0], 0
	s.runnable.remove(a)
}

// prioritizeLocked drops the priority of a, the actor of this step, at a
// drop step, and when it ran StarvationLimit steps in a row while other
// actors were runnable.
func (s *Scheduler) prioritizeLocked(a *actor) {
	switch {
	case s.runnable.len() == 1:
		s.streak = 0
	case a == s.last:
		s.streak++
	default:
		s.streak = 1
	}
	s.last = a
	drop := s.streak >= StarvationLimit
	for len(s.drops) > 0 && s.drops[0] == s.steps {
		s.drops = s.drops[1:]
		drop = true
	}
	if drop {
		s.streak = 0
		a.prio = s.floor
		s.floor--
		s.runnable.fix(a)
	}
}

// runQueue holds the runnable actors of a Scheduler, and keeps the index of
// each actor at its place in the queue.
type runQueue interface {
	len() int
	add(a *actor)
	remove(a *actor)
	// fix restores the order of the queue after the priority of a changed.
	fix(a *actor)
	// pick returns the actor of the next step, drawn from rng when the
	// queue picks at random.
	pick(rng *rand.Rand) *actor
}

// byName holds the runnable actors of a Uniform Scheduler in the order of
// their names, and picks one at random.
type byName struct{ actors []*actor }

func (q *byName) len() int { return len(q.actors) }

func (q *byName) add(a *actor) {
	i, _ := slices.BinarySearchFunc(q.actors, a.id, func(b *actor, id ActorID) int { return strings.Compare(string(b.id), string(id)) })
	q.actors = slices.Insert(q.actors, i, a)
	q.renumber(i)
}

func (q *byName) remove(a *actor) {
	i := a.index
	q.actors = slices.Delete(q.actors, i, i+1)
	a.index = -1
	q.renumber(i)
}

// fix does nothing: the order of names does not depend on priorities.
func (q *byName) fix(*actor) {}

func (q *byName) pick(rng *rand.Rand) *actor { return q.actors[rng.IntN(len(q.actors))] }

// renumber sets the index of each actor from place i on.
func (q *byName) renumber(i int) {
	for ; i < len(q.actors); i++ {
		q.actors[i].index = i
	}
}

// byPriority holds the runnable actors of a PCT Scheduler, with the highest
// priority first. Actors of the same priority come in the order of their
// names.
type byPriority struct{ h heapx.Heap[*actor] }

func newByPriority() *byPriority {
	return &byPriority{h: heapx.NewIndexed(
		func(a, b *actor) bool {
			if a.prio != b.prio {
				return a.prio > b.prio
			}
			return a.id < b.id
		},
		func(a *actor, i int) { a.index = i },
	)}
}

func (q *byPriority) len() int { return q.h.Len() }

func (q *byPriority) add(a *actor) { q.h.Push(a) }

func (q *byPriority) remove(a *actor) { q.h.Remove(a.index) }

func (q *byPriority) fix(a *actor) { q.h.Fix(a.index) }

func (q *byPriority) pick(*rand.Rand) *actor {
	a, _ := q.h.Peek()
	return a
}

// eventBefore orders the pending events with the earliest first. Events of
// the same time come in the order of the names of their actors, and of their
// scheduling on one actor, so the order does not depend on which goroutine
// scheduled first.
func eventBefore(a, b *Event) bool {
	if a.at != b.at {
		return a.at < b.at
	}
	if a.actor != b.actor {
		return a.actor.id < b.actor.id
	}
	return a.seq < b.seq
}
