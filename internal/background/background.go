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
//     its steps when something wakes the task, or when a deadline of the
//     task comes.
//
// # Tasks
//
// The owner of a task registers it with Executor.Register. A step does a
// bounded amount of work, and returns a Next: the task has work again now,
// at a time on the clock of the executor, or only when something wakes it.
// A step never waits for time: it returns the time instead. A step can wait
// for a stage, for a lock of a request, or for the disk. It never waits for
// another task, because in the stepped mode that task runs only when the
// test asks for it.
//
// The steps of one task never overlap. The steps of different tasks run at
// the same time in the free mode.
//
// Task.Wake does not wait. Wakes coalesce: several wakes before a step make
// one step. A wake while a step runs makes one more step after it, so no
// wake is lost. A wake of a task that is already awake is one atomic swap,
// which also orders the writes of the waker before the next step.
//
// A step that returns an error stops its task: the executor calls the
// failure function of the task and runs no more steps of it. The executor
// is not quiet until that function returned. A step that can try again
// handles its error itself, and returns when to try. Task.Close
// starts no more steps, cancels the context of the steps, waits for the step
// in flight, and removes the task. It returns the error of a step that ended
// while it waited, because the cancel can make the step fail. The owner
// closes its tasks in the order that it needs; the executor knows no order.
//
// # Deadlines
//
// In the free mode, the executor keeps one timer, from clock.NewTimerAt on
// its clock, for the earliest deadline of the tasks whose class is not
// paused.
// So a clock.Virtual fires it on virtual time. When the timer fires, the
// executor reads the clock again, and runs each task whose deadline is at
// that time or before it. In the stepped mode, the executor has no timer: it
// compares the deadlines with the clock when the test asks for a step.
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
	"container/heap"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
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
	// cond is broadcast when a step ends, a task closes, a class resumes, or
	// the timer stops: when a wait for quiet, for a pause, or for a close
	// can end.
	cond   sync.Cond
	closed bool
	// tasks and stages are the registered tasks and stages. Each knows its
	// place in them.
	tasks  []*Task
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
	ready []*Task
	// waiting holds the tasks with a deadline of each class, with the
	// earliest deadline first.
	waiting [classCount]deadlines
	// gen changes when a task wakes or a step starts.
	gen uint64
	// steps is the number of the steps that ended since the last return of
	// RunUntilQuiet, by the name of the task.
	steps map[string]int

	// timerOn is true while the goroutine of the timer runs, in the free
	// mode, and armedAt is the deadline for which it waits. rearm wakes it.
	timerOn bool
	armedAt time.Time
	rearm   chan struct{}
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
	e.cond.L = &e.mu
	return e
}

// Pause starts no more steps of the tasks of class c, and returns after the
// steps in flight of that class ended. A step must not call it for its own
// class, because Pause would wait for that step.
func (e *Executor) Pause(c Class) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.paused[c] = true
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
	quiet := e.tasksQuietLocked(e.clock.Now())
	next, _ := e.earliestLocked()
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
// stage is still registered: the owner closes them first.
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
	for e.timerOn {
		e.cond.Wait()
	}
	return nil
}

// tasksQuietLocked reports whether no step runs, and no task whose class is
// not paused can run at now. The caller holds mu.
func (e *Executor) tasksQuietLocked(now time.Time) bool {
	if e.reporting > 0 {
		return false
	}
	for c := range classCount {
		if e.running[c] > 0 {
			return false
		}
		if !e.paused[c] && e.waiting[c].dueAt(now) {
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
// not paused, and false when they have none. The caller holds mu.
func (e *Executor) earliestLocked() (time.Time, bool) {
	var at time.Time
	found := false
	for c := range classCount {
		if e.paused[c] || len(e.waiting[c]) == 0 {
			continue
		}
		if top := e.waiting[c][0].at; !found || top.Before(at) {
			at, found = top, true
		}
	}
	return at, found
}

// fireDueLocked makes each task whose class is not paused and whose
// deadline is at now or before it able to run, in the order of the
// deadlines. The caller holds mu.
func (e *Executor) fireDueLocked(now time.Time) {
	for {
		first := -1
		for c := range classCount {
			if e.paused[c] || !e.waiting[c].dueAt(now) {
				continue
			}
			if first < 0 || e.waiting[c][0].at.Before(e.waiting[first][0].at) {
				first = c
			}
		}
		if first < 0 {
			return
		}
		t := heap.Pop(&e.waiting[first]).(*Task)
		e.readyLocked(t)
	}
}

// deadlines is a heap of tasks with the earliest deadline first.
type deadlines []*Task

func (h deadlines) Len() int { return len(h) }

func (h deadlines) Less(i, j int) bool { return h[i].at.Before(h[j].at) }

func (h deadlines) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *deadlines) Push(x any) {
	t := x.(*Task)
	t.index = len(*h)
	*h = append(*h, t)
}

func (h *deadlines) Pop() any {
	old := *h
	t := old[len(old)-1]
	old[len(old)-1] = nil
	t.index = -1
	*h = old[:len(old)-1]
	return t
}

// dueAt reports whether the earliest deadline of h is at now or before it.
func (h deadlines) dueAt(now time.Time) bool { return len(h) > 0 && !h[0].at.After(now) }
