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
// at a time on the clock of the executor, once a duration passed, or only
// when something wakes or schedules it. A step never waits for time: it
// returns the time instead. A step can wait for a stage, for a lock of a
// request, or for the disk. It never waits for another task, because in the
// stepped mode that task runs only when the test asks for it.
//
// The steps of one task never overlap. The steps of different tasks run at
// the same time in the free mode.
//
// Task.Wake does not wait. Wakes coalesce: several wakes before a step make
// one step. A wake while a step runs makes one more step after it, so no
// wake is lost. A wake of a task that is already awake is one atomic swap,
// which also orders the writes of the waker before the next step.
//
// Task.Schedule does not wait. It arms an idle task for a deadline on the
// clock without making it able to run before that time. When the task is
// waiting for a later deadline, Schedule moves that deadline earlier. When
// the given time is at or before the current clock time, the task becomes
// able to run now, as Wake does. Unlike Wake, Schedule does nothing when the
// task is ready, running, waiting at or before the given time, elapsing,
// failed, or closed.
//
// Task.ScheduleAfter does not wait. It arms an idle task to run after a
// duration, measured as Next.After is. When the duration is not positive, the
// task becomes able to run now, as Wake does. Unlike Wake and Schedule,
// ScheduleAfter does nothing when the task is not idle.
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
// # Deadlines and durations
//
// A task waits for one of two kinds of time. Next.At is a time on the clock
// of the executor, for work that the time of the data makes due, such as an
// expiry: a clock that goes back delays it, and a clock that stops holds
// it, as they hold the data. Next.After is a duration that passes after the
// step, for work that only spaces itself out, such as a pace. The executor
// measures it as Elapsed does: on its clock in the stepped mode, so that a
// test moves through it with the clock; and in the free mode on OS monotonic
// time plus advances of test clocks (testport os_clock advances and
// clock.Virtual advances), never on the wall clock or a frozen Virtual, so
// that a clock that goes back, stops, or freezes neither delays it nor holds
// it. While a clock.Virtual is frozen, the executor applies the 10ms floor
// described below to repeated Next.After waits at the same monotonic reading.
//
// In the free mode, the goroutine of the timer waits on two timers: one
// from clock.NewTimerAt on the clock, for the earliest deadline of the
// tasks whose class is not paused, so a clock.Virtual fires it on virtual
// time; and one from clock.NewElapsedTimer, for the earliest end of their
// durations. When a timer fires, the executor reads the clock and the
// elapsed reading again, and runs each task whose time came. A move of the
// operating system clock by a test of the test-only build, or an advance of
// a clock.Virtual, wakes the goroutine of the timer so it reads both again
// at once. On a running clock, Next.After has no backoff floor. While a
// clock.Virtual is frozen, a repeated Next.After wait at the same monotonic
// reading as the task's previous Next.After wait floors only the elapsed
// timer wait at 10ms. This floor keeps the unfloored elapsed end exact and
// prevents a spin near a monotonic deadline. The remembered reading survives Next.More
// steps and clears when the reading changes, the task wakes, the step
// returns Next.At, or the task becomes idle. When Advance changes the
// clock's monotonic reading, the executor releases the floor at once on all
// elapsing tasks, including those of a paused class, restores the unfloored
// elapsed end, and fires any unpaused task whose end already passed. In the
// stepped mode, the executor has no timer and applies no backoff: a duration
// is the deadline at the time of the clock at the end of the step plus the
// duration, and the executor compares the deadlines with the clock when the
// test asks for a step.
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
	// waiting holds the tasks with a deadline of each class, with the
	// earliest deadline first, and elapsing the tasks that wait for a
	// duration in the free mode, with the earliest end first.
	waiting  [classCount]deadlines
	elapsing [classCount]monoDeadlines
	// gen changes when a task wakes or a step starts.
	gen uint64
	// steps is the number of the steps that ended since the last return of
	// RunUntilQuiet, by the name of the task.
	steps map[string]int

	// timerOn is true while the goroutine of the timer runs, in the free
	// mode. armedAt is the deadline for which it waits, and armedEnd the
	// end of a duration, as clock.ElapsedNow reads it; each is zero when it
	// waits for none. rearm wakes it.
	timerOn  bool
	armedAt  time.Time
	armedEnd clock.Mono
	rearm    chan struct{}

	// startedAt is the time of the clock at New in the stepped mode, and
	// startedEnd is the reading of clock.ElapsedNow at New in the free mode.
	startedAt  time.Time
	startedEnd clock.Mono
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
		e.waiting[c] = newDeadlines()
		e.elapsing[c] = newMonoDeadlines()
	}
	e.cond.L = &e.mu
	if e.stepped {
		e.startedAt = e.clock.Now()
	} else {
		e.startedEnd = clock.ElapsedNow(e.clock)
	}
	return e
}

// Elapsed returns the time that passed since New, as the executor measures
// Next.After: on its clock in the stepped mode, and in the free mode on OS
// monotonic time plus advances of test clocks. A step that spaces work out
// over several steps, such as a pace that began in an earlier step, takes the
// readings of Elapsed, and returns the rest of the time as After.
func (e *Executor) Elapsed() time.Duration {
	if e.stepped {
		return e.clock.Now().Sub(e.startedAt)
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
	now, mono := e.nowAndMono()
	quiet := e.tasksQuietLocked(now, mono)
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

// nowAndMono returns the current clock time and, in the free mode, the
// elapsed reading.
func (e *Executor) nowAndMono() (time.Time, clock.Mono) {
	now := e.clock.Now()
	if e.stepped {
		return now, clock.Mono{}
	}
	return now, clock.ElapsedNow(e.clock)
}

// tasksQuietLocked reports whether no step runs, and no task whose class is
// not paused can run at now, or at the elapsed reading mono in the free
// mode. In the free mode, it first releases any frozen Virtual backoff whose
// monotonic reading moved and re-arms the timer when one changed. The caller
// holds mu.
func (e *Executor) tasksQuietLocked(now time.Time, mono clock.Mono) bool {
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
		if e.waiting[c].dueAt(now) {
			return false
		}
		if !e.stepped && e.elapsing[c].dueAt(mono) {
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
// not paused, or the zero time when they have none. In the free mode, the
// deadline of a task waiting for a duration is now plus the non-negative
// time from the monotonic reading of the clock to its clockEnd. The elapsed
// reading is not used here, because it moves while now stands on a frozen
// clock.Virtual. The caller holds mu.
func (e *Executor) earliestLocked(now time.Time) time.Time {
	at, ok := earliestAt(&e.waiting, &e.paused)
	if e.stepped {
		return at
	}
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

// earliestAt returns the earliest wall-clock deadline of the heaps hs of the
// classes that are not paused, and false when they hold none.
func earliestAt(hs *[classCount]deadlines, paused *[classCount]bool) (time.Time, bool) {
	var at time.Time
	found := false
	for c := range classCount {
		top, ok := hs[c].Peek()
		if paused[c] || !ok {
			continue
		}
		if !found || top.at.Before(at) {
			at, found = top.at, true
		}
	}
	return at, found
}

// earliestEnd returns the earliest elapsed end of the heaps hs of the classes
// that are not paused, and false when they hold none.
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

// fireDueLocked makes each task whose class is not paused, and whose
// deadline is at now or before it, or whose duration passed, able to run:
// the deadlines first, each kind in the order of its times. The caller
// holds mu.
func (e *Executor) fireDueLocked(now time.Time) {
	e.fireWaitingLocked(now)
	if !e.stepped {
		e.releaseBackoffLocked()
		e.fireElapsingLocked(clock.ElapsedNow(e.clock))
	}
}

// releaseBackoffLocked restores exactEnd on any backed-off task in e.elapsing
// whose clock.Virtual monotonic reading has changed since its previous
// Next.After wait. It reports whether any task was restored. The caller holds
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

// fireWaitingLocked makes each task of e.waiting whose class is not paused
// and whose deadline is at now or before it able to run, in deadline order.
// The caller holds mu.
func (e *Executor) fireWaitingLocked(now time.Time) {
	for {
		first := -1
		var firstAt time.Time
		for c := range classCount {
			if e.paused[c] || !e.waiting[c].dueAt(now) {
				continue
			}
			if top, _ := e.waiting[c].Peek(); first < 0 || top.at.Before(firstAt) {
				first, firstAt = c, top.at
			}
		}
		if first < 0 {
			return
		}
		t, _ := e.waiting[first].Pop()
		e.readyLocked(t)
	}
}

// fireElapsingLocked makes each task of e.elapsing whose class is not paused
// and whose elapsed end is at now or before it able to run, in end order.
// The caller holds mu.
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

// deadlines is a heap of tasks with the earliest wall-clock deadline first.
// The index of each task is its place in the heap.
type deadlines struct{ heapx.Heap[*task] }

func newDeadlines() deadlines {
	return deadlines{heapx.NewIndexed(
		func(a, b *task) bool { return a.at.Before(b.at) },
		func(t *task, i int) { t.index = i },
	)}
}

// dueAt reports whether the earliest deadline of h is at now or before it.
func (h *deadlines) dueAt(now time.Time) bool {
	t, ok := h.Peek()
	return ok && !t.at.After(now)
}

// monoDeadlines is a heap of tasks with the earliest elapsed end first. The
// index of each task is its place in the heap.
type monoDeadlines struct{ heapx.Heap[*task] }

func newMonoDeadlines() monoDeadlines {
	return monoDeadlines{heapx.NewIndexed(
		func(a, b *task) bool { return a.end.Before(b.end) },
		func(t *task, i int) { t.index = i },
	)}
}

// dueAt reports whether the earliest elapsed end of h is at now or before it.
func (h *monoDeadlines) dueAt(now clock.Mono) bool {
	t, ok := h.Peek()
	return ok && !now.Before(t.end)
}
