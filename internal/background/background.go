// Package background runs the work of the server that goes on beside the
// requests. Where a piece of work runs depends on who waits for it:
//
//   - A request waits for its own work, such as the reads of a scatter. The
//     request runs that work, on several goroutines through ForkJoin when
//     the parts can run at the same time. ForkJoin returns after the last
//     part, so the work never outlives the request.
//   - Any later request can wait for a stage, such as a loop that writes or
//     applies the entries that requests commit. A stage runs at once
//     whenever it can. Executor.Stage starts it on a goroutine of the
//     executor, and Stage.Stop stops it and waits for it.
//   - No request waits for a task, such as a compaction or a transition over
//     time. A task is a step function, not a goroutine. The executor runs
//     its steps when something wakes or schedules the task, or when a
//     deadline of the task comes.
//
// # Tasks
//
// The owner of a task registers it with Executor.Register. A step does a
// bounded amount of work, and returns a Next: the task has work again now,
// once a duration passed, once Elapsed reaches a reading, or only when
// something wakes or schedules it. A step never waits for time: it returns
// the time instead. A step can wait for a stage, for a lock of a request, or
// for the disk. It never waits for another task, because in the stepped mode
// that task runs only when the test asks for it.
//
// The steps of one task never overlap. The steps of different tasks run at
// the same time in the free mode.
//
// Task.Wake does not wait. Wakes coalesce: several wakes before a step make
// one step. A wake while a step runs makes one more step after it, so no
// wake is lost. A wake of a task that is already awake is one atomic swap,
// which also orders the writes of the waker before the next step.
//
// Task.ScheduleAfter does not wait. It arms an idle task to run after a
// duration, measured as After is. When the duration is not positive, the
// task becomes able to run now, as Wake does. Unlike Wake, ScheduleAfter does
// nothing when the task is not idle.
//
// A step that returns an error stops its task: the executor calls the
// failure function of the task and runs no more steps of it. The executor
// is not quiet until that function returned. A step that can try again
// handles its error itself, and returns when to try. Task.Close
// starts no more steps, cancels the context of the steps, waits for the step
// in flight, and removes the task. It does not wait for a failure function
// that is already running; Executor.Close waits for it. It returns the error
// of a step that ended while it waited, because the cancel can make the step
// fail. The owner closes its tasks in the order that it needs; the executor
// knows no order.
//
// An owner whose tasks come and go while it runs, such as one for each object
// of the catalog, registers them with Group.Register. Member.Retire ends one
// of them, and does not wait: a request or a stage that a step can wait for can
// call it. Group.Close waits for the last steps and the running failure
// functions of the whole group.
//
// # Durations
//
// A task can only wait for a duration (After) that passes after the step, or
// until Elapsed reaches a reading (Until). The executor measures both as
// Elapsed does: on Clock.MonoNow in the stepped mode, so that a test moves
// through them with the monotonic reading of the clock; and in the free mode
// on OS monotonic time plus advances of test clocks (testport os_clock
// advances and clock.Virtual advances), never on the wall clock or a frozen
// Virtual, so that a clock that goes back, stops, or freezes neither delays
// them nor holds them. Until avoids shifting a deadline when time advances
// between a step reading Elapsed and the step returning. While a clock.Virtual
// is frozen, the executor applies the 10ms floor described below to repeated
// waits at the same monotonic reading.
//
// In the free mode, the goroutine of the timer waits on one timer from
// clock.NewElapsedTimer, for the earliest end of the durations of the tasks
// whose class is not paused. When the timer fires, the executor reads the
// elapsed reading again, and runs each task whose duration passed. A move of
// the operating system clock by a test of the test-only build, or an advance
// of a clock.Virtual, wakes the goroutine of the timer so it reads again at
// once. On a running clock, After and Until waits have no backoff floor. While
// a clock.Virtual is frozen, a repeated After or Until wait at the same
// monotonic reading as the task's previous After or Until wait floors only the
// elapsed timer wait at 10ms. This floor keeps the unfloored elapsed end exact
// and prevents a spin near a monotonic deadline. The remembered reading
// survives Now and already-elapsed Until steps and clears when the reading
// changes, the task wakes, or the task becomes idle. When Advance changes the clock's monotonic reading, the
// executor releases the floor at once on all elapsing tasks, including those
// of a paused class, restores the unfloored elapsed end, and fires any
// unpaused task whose end already passed. In the stepped mode, the executor
// has no timer and applies no backoff: a duration ends at Clock.MonoNow at
// the end of the step plus the duration, and the executor compares those ends
// with Clock.MonoNow when the test asks for a step.
//
// # Classes and pause
//
// Each task has a Class. Pause of a class starts no more steps of the tasks
// of that class, and returns after their steps in flight ended. The executor
// keeps the wakes and the deadlines of those tasks, and Resume runs them. A
// class that is paused before its tasks register runs no step of them.
//
// # Quiet
//
// At the time T of its clock, the executor is quiet when no step runs, no
// task whose class is not paused is awake or has a deadline at T or before
// it, and every stage caught up. Work that a later deadline makes does not
// break quiet. Executor.Quiet also returns the earliest deadline, so a test
// can check that nothing happens later. Work of requests is not counted:
// quiet says whether something moves when no request runs.
//
// In the free mode, a task waiting for a duration has work only once its
// duration passes on the elapsed reading, never because the wall clock moved
// ahead of it. For quiet, its earliest deadline is the current clock time
// plus the non-negative part of the unfloored duration that the monotonic
// reading of the clock has not passed. That reading stands on a frozen
// clock.Virtual, so the deadline does not come closer as OS time passes,
// and an advance to the deadline reaches the duration even while the task
// is backed off. A set of the wall clock does not move the reading.
// Advancing a clock.Virtual past that duration also advances the elapsed
// reading and
// wakes the executor, so backgroundtest.RunFor runs the step in
// RunUntilQuiet without waiting on real time. A jump of the wall clock alone
// leaves the task not due, so RunUntilQuiet returns at once and Quiet
// reports the remaining duration relative to the new clock time.
//
// # Modes
//
// The executor has one implementation, which runs in one of two modes. The
// packages that register tasks do not know the mode.
//
//   - The free mode runs each task that has work on a goroutine of its own,
//     which ends when the task has no work. A task with no work has no
//     goroutine. The server uses this mode.
//   - The stepped mode runs a step only when a test asks for it, with Step or
//     RunUntilQuiet, on the goroutine of the test. It starts no goroutine for
//     the tasks. Step runs the task that the function Pick of the Options
//     picks among the tasks that can run, by default the one that became
//     able to run first.
//
// Stages run on goroutines in both modes. RunUntilQuiet means the same in
// both modes: it returns when the executor is quiet. In the stepped mode, it
// runs the steps itself. The executor waits for steps on a sync.Cond, and
// for a stage on the channel that the stage gives, so the waits work in a
// bubble of testing/synctest and outside one, without a goroutine or a time
// limit in the test.
package background

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
)

// Class is a class of tasks. Pause and Resume stop and start the tasks of
// one class.
type Class uint8

const (
	// Autonomous tasks change the state that clients read, over time and
	// with no request: deliveries, the expiry of deliveries, the fires of
	// schedules, and the transitions of events over time.
	Autonomous Class = iota
	// Maintenance tasks keep the physical state, and change no answer:
	// compaction, checkpoints, and the removal of records that no answer
	// reads.
	Maintenance
)

// classCount is the number of classes.
const classCount = int(Maintenance) + 1

func (c Class) String() string {
	switch c {
	case Autonomous:
		return "autonomous"
	case Maintenance:
		return "maintenance"
	}
	return fmt.Sprintf("class %d", uint8(c))
}

// Options are the settings of an executor.
type Options struct {
	// Clock is the clock of the deadlines. The free mode waits for a
	// deadline on a timer of this clock. nil is clock.Real.
	Clock clock.Clock
	// Stepped makes the executor run a step only when Step or RunUntilQuiet
	// asks for one, on the goroutine of the caller.
	Stepped bool
	// Pick picks the task whose step Step runs, in the stepped mode. It gets
	// the names of the tasks that can run, in the order in which they became
	// able to run, and returns the index of one of them. It runs with the
	// lock of the executor held, so it must not call the executor. nil picks
	// the first.
	Pick func(ready []string) int
}

// Executor runs the tasks and the stages of one owner, such as a node. One
// process can hold several executors.
type Executor struct {
	clock   clock.Clock
	stepped bool
	pick    func(ready []string) int

	mu sync.Mutex
	// cond is broadcast when a step ends, a failure function ends, a task
	// closes, a class resumes, or the timer stops: when a wait for quiet, for
	// a pause, or for a close can end.
	cond   sync.Cond
	closed bool
	// tasks and stages are the registered tasks and stages. Each knows its
	// place in them.
	tasks  []*task
	stages []*Stage
	paused [classCount]bool
	// running is the number of the steps in flight of each class, and
	// reporting the number of the failed steps whose failure function
	// runs.
	running   [classCount]int
	reporting int
	// ready holds the tasks that can run now and wait for a step, in the
	// order in which they became able to run. In the free mode, it holds
	// only tasks of a paused class.
	ready []*task
	// elapsing holds the tasks that wait for a duration in each class, with
	// the earliest end first (by Clock.MonoNow in stepped mode and by
	// clock.ElapsedNow in free mode).
	elapsing [classCount]monoDeadlines
	// gen changes when a task wakes or a step starts.
	gen uint64
	// steps is the number of the steps that ended since the last return of
	// RunUntilQuiet, by the name of the task.
	steps map[string]int

	// timerOn is true while the goroutine of the timer runs, in the free
	// mode. armedEnd is the end of the duration for which it waits, as
	// clock.ElapsedNow reads it, or zero when it waits for none. rearm wakes
	// it.
	timerOn  bool
	armedEnd clock.Mono
	rearm    chan struct{}

	// startedMono is Clock.MonoNow at New in the stepped mode, and startedEnd
	// is clock.ElapsedNow at New in the free mode.
	startedMono clock.Mono
	startedEnd  clock.Mono
}

// New returns an executor with the settings of o.
func New(o Options) *Executor {
	c := o.Clock
	if c == nil {
		c = clock.Real{}
	}
	e := &Executor{
		clock: c, stepped: o.Stepped, pick: o.Pick,
		steps: make(map[string]int),
		rearm: make(chan struct{}, 1),
	}
	for c := range classCount {
		e.elapsing[c] = newMonoDeadlines()
	}
	e.cond.L = &e.mu
	if e.stepped {
		e.startedMono = e.clock.MonoNow()
	} else {
		e.startedEnd = clock.ElapsedNow(e.clock)
	}
	return e
}

// Elapsed returns the time that passed since New, as the executor measures
// After and Until: on Clock.MonoNow in the stepped mode, and in the free mode
// on OS monotonic time plus advances of test clocks. A step that waits for a
// deadline computed from Elapsed returns that reading with Until so advances
// before the step returns do not push the wait later.
func (e *Executor) Elapsed() time.Duration {
	if e.stepped {
		return e.clock.MonoNow().Sub(e.startedMono)
	}
	return clock.ElapsedNow(e.clock).Sub(e.startedEnd)
}

// Pause starts no more steps of the tasks of class c, and returns after the
// steps in flight of that class ended. A step must not call it for its own
// class, because Pause would wait for that step.
func (e *Executor) Pause(c Class) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.paused[c] = true
	e.disarmLocked()
	for e.running[c] > 0 {
		e.cond.Wait()
	}
}

// Resume runs the tasks of class c again: the tasks that a wake or a
// deadline made able to run during the pause run.
func (e *Executor) Resume(c Class) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.paused[c] {
		return
	}
	e.paused[c] = false
	if !e.stepped {
		held := e.ready
		e.ready = nil
		for _, t := range held {
			if t.class == c {
				e.startLocked(t)
			} else {
				e.ready = append(e.ready, t)
			}
		}
		e.armLocked()
	}
	e.cond.Broadcast()
}

// Quiet reports whether the executor is quiet at the time of its clock, and
// returns the earliest deadline of the tasks whose class is not paused, or
// the zero time when they have none.
func (e *Executor) Quiet() (bool, time.Time) {
	e.mu.Lock()
	now := e.clock.WallNow().Time()
	mono := e.waitNow()
	quiet := e.tasksQuietLocked(mono)
	next := e.earliestLocked(now)
	stages := slices.Clone(e.stages)
	e.mu.Unlock()
	for _, s := range stages {
		if !quiet {
			break
		}
		quiet = s.caughtUpNow()
	}
	return quiet, next
}

// Close closes the executor. It fails, and changes nothing, when a task or a
// stage is still registered: the owner closes them first. It returns after the
// timer and the running failure functions ended. A failure function of a task
// must not call Close of the executor, because Close would wait for that
// function.
func (e *Executor) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.tasks) > 0 || len(e.stages) > 0 {
		var names []string
		for _, t := range e.tasks {
			names = append(names, "task "+t.name)
		}
		for _, s := range e.stages {
			names = append(names, "stage "+s.name)
		}
		slices.Sort(names)
		return fmt.Errorf("close the background executor: %d tasks and %d stages are still registered: %s", len(e.tasks), len(e.stages), strings.Join(names, ", "))
	}
	e.closed = true
	if e.timerOn {
		e.signalTimer()
	}
	for e.timerOn || e.reporting > 0 {
		e.cond.Wait()
	}
	return nil
}

// waitNow returns the monotonic reading against which e.elapsing ends are
// compared: Clock.MonoNow in stepped mode, and clock.ElapsedNow in free mode.
func (e *Executor) waitNow() clock.Mono {
	if e.stepped {
		return e.clock.MonoNow()
	}
	return clock.ElapsedNow(e.clock)
}

// tasksQuietLocked reports whether no step runs, and no task whose class is
// not paused can run at mono. In the free mode, it first releases any frozen
// Virtual backoff whose monotonic reading moved and re-arms the timer when
// one changed. The caller holds mu.
func (e *Executor) tasksQuietLocked(mono clock.Mono) bool {
	if e.reporting > 0 {
		return false
	}
	if !e.stepped && e.releaseBackoffLocked() {
		e.armLocked()
	}
	for c := range classCount {
		if e.running[c] > 0 {
			return false
		}
		if e.paused[c] {
			continue
		}
		if e.elapsing[c].dueAt(mono) {
			return false
		}
	}
	for _, t := range e.ready {
		if !e.paused[t.class] {
			return false
		}
	}
	return true
}

// earliestLocked returns the earliest deadline of the tasks whose class is
// not paused, or the zero time when they have none. The deadline of a task
// waiting for a duration is now plus the non-negative time from the monotonic
// reading of the clock to its clockEnd. The elapsed reading is not used here,
// because it moves while now stands on a frozen clock.Virtual. The caller
// holds mu.
func (e *Executor) earliestLocked(now time.Time) time.Time {
	var at time.Time
	ok := false
	clockMono := e.clock.MonoNow()
	for c := range classCount {
		if e.paused[c] {
			continue
		}
		for t := range e.elapsing[c].All() {
			cand := now.Add(max(0, t.clockEnd.Sub(clockMono)))
			if !ok || cand.Before(at) {
				at, ok = cand, true
			}
		}
	}
	return at
}

// earliestEnd returns the earliest end of the heaps hs of the classes that
// are not paused, and false when they hold none.
func earliestEnd(hs *[classCount]monoDeadlines, paused *[classCount]bool) (clock.Mono, bool) {
	var end clock.Mono
	found := false
	for c := range classCount {
		top, ok := hs[c].Peek()
		if paused[c] || !ok {
			continue
		}
		if !found || top.end.Before(end) {
			end, found = top.end, true
		}
	}
	return end, found
}

// fireDueLocked makes each task whose class is not paused and whose duration
// passed able to run, in end order. The caller holds mu.
func (e *Executor) fireDueLocked() {
	if !e.stepped {
		e.releaseBackoffLocked()
	}
	e.fireElapsingLocked(e.waitNow())
}

// releaseBackoffLocked restores exactEnd on any backed-off task in e.elapsing
// whose clock.Virtual monotonic reading has changed since its previous After
// or Until wait. It reports whether any task was restored. The caller holds
// mu.
func (e *Executor) releaseBackoffLocked() bool {
	v, ok := e.clock.(*clock.Virtual)
	if !ok {
		return false
	}
	var cur clock.Mono
	haveCur := false
	released := false
	for c := range classCount {
		var moved []*task
		for t := range e.elapsing[c].All() {
			if t.end == t.exactEnd {
				continue
			}
			if !haveCur {
				cur, haveCur = v.MonoNow(), true
			}
			if prev, has := t.waitMono.Get(); has && cur != prev {
				moved = append(moved, t)
			}
		}
		for _, t := range moved {
			t.end = t.exactEnd
			t.waitMono = opt.None[clock.Mono]()
			e.elapsing[c].Fix(t.index)
			released = true
		}
	}
	return released
}

// fireElapsingLocked makes each task of e.elapsing whose class is not paused
// and whose end is at now or before it able to run, in end order. The caller
// holds mu.
func (e *Executor) fireElapsingLocked(now clock.Mono) {
	for {
		first := -1
		var firstEnd clock.Mono
		for c := range classCount {
			if e.paused[c] || !e.elapsing[c].dueAt(now) {
				continue
			}
			if top, _ := e.elapsing[c].Peek(); first < 0 || top.end.Before(firstEnd) {
				first, firstEnd = c, top.end
			}
		}
		if first < 0 {
			return
		}
		t, _ := e.elapsing[first].Pop()
		e.readyLocked(t)
	}
}

// monoDeadlines is a heap of tasks with the earliest monotonic end first. The
// index of each task is its place in the heap.
type monoDeadlines struct{ heapx.Heap[*task] }

func newMonoDeadlines() monoDeadlines {
	return monoDeadlines{heapx.NewIndexed(
		func(a, b *task) bool { return a.end.Before(b.end) },
		func(t *task, i int) { t.index = i },
	)}
}

// dueAt reports whether the earliest end of h is at now or before it.
func (h *monoDeadlines) dueAt(now clock.Mono) bool {
	t, ok := h.Peek()
	return ok && !now.Before(t.end)
}
