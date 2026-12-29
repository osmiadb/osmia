package background

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
)

// frozenWaitBackoff floors repeated Next.After elapsed waits in free mode
// while a frozen clock.Virtual makes no monotonic progress, preventing tight
// spin loops near monotonic deadlines.
const frozenWaitBackoff = 10 * time.Millisecond

// Next says when a task has work again. A step returns it. When More is
// false, At is zero, and After is not positive, the task has work only when
// something wakes it. A step sets one field at most: the executor takes
// More first, then At, then After.
type Next struct {
	// More is true when the task has work now: its next step runs without a
	// wake or a deadline.
	More bool
	// At, when it is not zero, is the time on the clock of the executor at
	// which the task has work: work that the time of the data makes due,
	// such as an expiry. A time that came already is now.
	At time.Time
	// After, when it is positive, is the time that passes after the end of
	// the step before the task has work, such as a pace. The executor
	// measures it as Elapsed does.
	After time.Duration
}

// Step is one step of a task. It does a bounded amount of work, and returns
// when the task has work again. Its context ends when the task closes.
type Step func(ctx context.Context) (Next, error)

// taskState is where a task is in the executor.
type taskState uint8

const (
	// idle: the task has no work, and waits for a wake or a schedule.
	idle taskState = iota
	// ready: the task can run, and waits for a step, in the ready list of
	// the executor.
	ready
	// waiting: the task has work at its deadline, in the heap of the
	// deadlines of its class.
	waiting
	// elapsing: the task has work once a time passed on the unfreezable
	// elapsed reading, in the free mode, in the heap of the durations of
	// its class.
	elapsing
	// running: a step of the task runs.
	running
	// failed: a step of the task returned an error. No more steps run.
	failed
	// closed: the task closed.
	closed
)

// taskOwner owns the lifecycle state that differs between a task of
// Executor.Register and a task of a Group. Every task has a non-nil owner.
type taskOwner interface {
	addLocked(t *task)
	endClosingLocked(t *task, err error) (report bool)
	beginReportLocked()
	endReportLocked()
}

// task is the executor entry shared by Task and Member.
type task struct {
	e      *Executor
	name   string
	class  Class
	step   Step
	failed func(error)
	ctx    context.Context
	cancel context.CancelFunc
	// awake is true when a wake came that no step took yet. A step takes
	// the wakes before it starts.
	awake atomic.Bool
	owner taskOwner

	// The fields below are guarded by the lock of the executor.
	state taskState
	// closing is true once Close or Member.Retire began: no more steps start.
	closing bool
	// at is the deadline of the task while it is waiting. end is the
	// reading of clock.ElapsedNow at which the elapsed timer wakes the task
	// while it is elapsing (possibly floored by frozenWaitBackoff), and
	// exactEnd is the unfloored elapsed end. clockEnd is the reading of the
	// MonoNow of the clock at which the duration has passed, from which
	// Quiet reports the deadline. waitMono records the
	// clock.Virtual monotonic reading at the previous Next.After wait in
	// free mode, preserved across Next.More steps, so repeated zero-progress
	// waits back off without delaying clock advances. index is its place in
	// the heap that holds it, or -1.
	at       time.Time
	end      clock.Mono
	exactEnd clock.Mono
	clockEnd clock.Mono
	waitMono opt.Val[clock.Mono]
	index    int
	// slot is the place of the task in the tasks of the executor.
	slot int
}

// Task is a task of an executor, as Register returns it.
type Task struct {
	t *task
	// err is the error of a step that ended while Close waited. The lock of
	// the executor guards it.
	err error
}

func (*Task) addLocked(*task) {}

func (t *Task) endClosingLocked(_ *task, err error) bool {
	t.err = err
	return false
}

func (*Task) beginReportLocked() {}

func (*Task) endReportLocked() {}

// Register registers a task with the name, the class, and the step. The task
// has no work until something wakes or schedules it. When a step returns an
// error, the executor runs no more steps of the task, and calls failed with
// the error, on the goroutine that ran the step, with no lock of the
// executor held. Register panics on a closed executor, and when the class is
// not a class of this package or step or failed is nil.
func (e *Executor) Register(name string, class Class, step Step, failed func(error)) *Task {
	h := &Task{}
	h.t = e.register(h, name, class, step, failed)
	return h
}

// register creates and registers a task owned by owner.
func (e *Executor) register(owner taskOwner, name string, class Class, step Step, failed func(error)) *task {
	if int(class) >= classCount {
		// Precondition: callers pass a defined Class constant (< classCount).
		panic(fmt.Sprintf("register the background task %q: %s is not a class of the executor", name, class))
	}
	if step == nil || failed == nil {
		// Precondition: callers supply non-nil step and failed callbacks.
		panic(fmt.Sprintf("register the background task %q: the step and the failure function must not be nil", name))
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &task{e: e, name: name, class: class, step: step, failed: failed, ctx: ctx, cancel: cancel, owner: owner, index: -1}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		cancel()
		// Precondition: callers register tasks only before closing the executor.
		panic(fmt.Sprintf("register the background task %q: the executor is closed", name))
	}
	owner.addLocked(t)
	t.slot = len(e.tasks)
	e.tasks = append(e.tasks, t)
	return t
}

// Wake tells the task that it has work. It does not wait. Wakes before a
// step make one step, and a wake while a step runs makes one more step
// after it.
func (t *Task) Wake() { t.t.wake() }

func (t *task) wake() {
	if t.awake.Swap(true) {
		return
	}
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.closing {
		return
	}
	t.waitMono = opt.None[clock.Mono]()
	e.gen++
	switch t.state {
	case idle:
		e.readyLocked(t)
	case waiting:
		e.waiting[t.class].Remove(t.index)
		e.readyLocked(t)
		e.disarmLocked()
	case elapsing:
		e.elapsing[t.class].Remove(t.index)
		e.readyLocked(t)
		e.disarmLocked()
	case ready, running, failed, closed:
	}
}

// Schedule arms an idle task for at, or moves the deadline of a waiting task
// earlier to at. If at is at or before the current clock time, the task
// becomes able to run now. Unlike Wake, Schedule does nothing when the task
// is ready, running, waiting at or before at, elapsing, failed, or closed.
func (t *Task) Schedule(at time.Time) { t.t.schedule(at) }

func (t *task) schedule(at time.Time) {
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.closing {
		return
	}
	switch t.state {
	case idle:
		e.gen++
		if !at.After(e.clock.Now()) {
			t.awake.Store(true)
			e.readyLocked(t)
			return
		}
		e.holdLocked(t, waiting, &e.waiting[t.class], at)
	case waiting:
		if !at.Before(t.at) {
			return
		}
		e.gen++
		e.waiting[t.class].Remove(t.index)
		if !at.After(e.clock.Now()) {
			t.awake.Store(true)
			e.readyLocked(t)
			e.disarmLocked()
			return
		}
		e.holdLocked(t, waiting, &e.waiting[t.class], at)
	case ready, running, elapsing, failed, closed:
	}
}

// ScheduleAfter arms an idle task to run after d, measured as Next.After is.
// Unlike Wake, it does nothing when the task is not idle. If d is not
// positive, the task becomes able to run now.
func (t *Task) ScheduleAfter(d time.Duration) { t.t.scheduleAfter(d) }

func (t *task) scheduleAfter(d time.Duration) {
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.closing || t.state != idle {
		return
	}
	e.gen++
	if d <= 0 || !e.waitLocked(t, Next{After: d}) {
		t.awake.Store(true)
		e.readyLocked(t)
	}
}

// Close starts no more steps of the task, cancels the context of its steps,
// waits for the step in flight, and removes the task from the executor. It
// does not wait for a failure function that is already running; Executor.Close
// waits for it. It returns the error of a step that ended while it waited. A
// step of the task must not call it, because Close would wait for that step.
// Close of a closed task returns nil.
func (t *Task) Close() error {
	e := t.t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	// closing comes before the cancel, so that a step that fails on the
	// cancel ends as a step of a closing task, and not as a failure.
	t.t.closing = true
	t.t.cancel()
	for t.t.state == running {
		e.cond.Wait()
	}
	if t.t.state == closed {
		return nil
	}
	e.removeLocked(t.t)
	err := t.err
	t.err = nil
	return err
}

// removeLocked removes t, of which no step runs, from the executor. The
// caller holds the lock of e.
func (e *Executor) removeLocked(t *task) {
	switch t.state {
	case ready:
		e.ready = slices.DeleteFunc(e.ready, func(r *task) bool { return r == t })
	case waiting:
		e.waiting[t.class].Remove(t.index)
		e.disarmLocked()
	case elapsing:
		e.elapsing[t.class].Remove(t.index)
		e.disarmLocked()
	case idle, failed, running, closed:
	}
	t.state = closed
	last := e.tasks[len(e.tasks)-1]
	e.tasks[t.slot], last.slot = last, t.slot
	e.tasks[len(e.tasks)-1] = nil
	e.tasks = e.tasks[:len(e.tasks)-1]
	e.cond.Broadcast()
}

// waitLocked makes t wait for the work that next says, and reports true, or
// reports false when t has work now. The caller holds the lock of e.
func (e *Executor) waitLocked(t *task, next Next) bool {
	switch {
	case !next.At.IsZero():
		t.waitMono = opt.None[clock.Mono]()
		if !next.At.After(e.clock.Now()) {
			return false
		}
		e.holdLocked(t, waiting, &e.waiting[t.class], next.At)
	case next.After > 0 && e.stepped:
		t.waitMono = opt.None[clock.Mono]()
		e.holdLocked(t, waiting, &e.waiting[t.class], e.clock.Now().Add(next.After))
	case next.After > 0:
		elapsed := clock.ElapsedNow(e.clock)
		t.exactEnd = elapsed.Add(next.After)
		mono := e.clock.MonoNow()
		t.clockEnd = mono.Add(next.After)
		end := t.exactEnd
		if v, ok := e.clock.(*clock.Virtual); ok && v.Read().Frozen {
			if prev, has := t.waitMono.Get(); has && mono == prev {
				end = elapsed.Add(max(next.After, frozenWaitBackoff))
			}
			t.waitMono = opt.Some(mono)
		} else {
			t.waitMono = opt.None[clock.Mono]()
		}
		e.holdElapsingLocked(t, end)
	default:
		t.waitMono = opt.None[clock.Mono]()
		t.state = idle
	}
	return true
}

// holdLocked puts t into the heap h in the state st, until at. The caller
// holds the lock of e.
func (e *Executor) holdLocked(t *task, st taskState, h *deadlines, at time.Time) {
	t.state, t.at = st, at
	h.Push(t)
	e.armLocked()
}

// holdElapsingLocked puts t into e.elapsing until end. The caller holds the
// lock of e.
func (e *Executor) holdElapsingLocked(t *task, end clock.Mono) {
	t.state, t.end = elapsing, end
	e.elapsing[t.class].Push(t)
	e.armLocked()
}

// readyLocked makes t able to run: in the free mode, its step starts at
// once, unless its class is paused. The caller holds the lock of e.
func (e *Executor) readyLocked(t *task) {
	if !e.stepped && !e.paused[t.class] {
		e.startLocked(t)
		return
	}
	t.state = ready
	e.ready = append(e.ready, t)
}

// startLocked starts the steps of t on a goroutine, in the free mode. The
// caller holds the lock of e.
func (e *Executor) startLocked(t *task) {
	t.state = running
	e.running[t.class]++
	e.gen++
	//detcheck:allow the goroutine of a background task, which ends when the task has no work
	go e.run(t)
}

// run runs the steps of t in the free mode, until t has no work now.
func (e *Executor) run(t *task) {
	for {
		t.awake.Swap(false)
		next, err := t.step(t.ctx)
		e.mu.Lock()
		again, report := e.endStepLocked(t, next, err)
		e.mu.Unlock()
		if report {
			e.report(t, err)
		}
		if !again {
			return
		}
	}
}

// beginReportLocked records that the failure function of t will run. The
// caller holds the lock of e.
func (e *Executor) beginReportLocked(t *task) {
	e.reporting++
	t.owner.beginReportLocked()
}

// report calls the failure function of t with err, after a step of t
// failed. The executor is not quiet until the call returns. Executor.Close
// waits for it, and Group.Close waits for it when t belongs to a group.
// Task.Close does not wait for it.
func (e *Executor) report(t *task, err error) {
	t.failed(err)
	e.mu.Lock()
	e.reporting--
	t.owner.endReportLocked()
	e.cond.Broadcast()
	e.mu.Unlock()
}

// endStepLocked records the end of a step of t that returned next and err.
// It reports whether the next step of t runs at once on the same goroutine,
// in the free mode, and whether the caller reports err to the failure
// function of t. The caller holds the lock of e.
func (e *Executor) endStepLocked(t *task, next Next, err error) (again, report bool) {
	e.running[t.class]--
	e.steps[t.name]++
	e.cond.Broadcast()
	switch {
	case t.closing:
		t.state = idle
		report = t.owner.endClosingLocked(t, err)
		if report {
			e.beginReportLocked(t)
		}
		return false, report
	case err != nil:
		t.state = failed
		e.beginReportLocked(t)
		return false, true
	case !next.More && !t.awake.Load() && e.waitLocked(t, next):
		return false, false
	}
	// Preserve waitMono across Next.More so multi-step passes (such as
	// scanning shards before waiting) still back off on a frozen Virtual.
	if t.awake.Load() {
		t.waitMono = opt.None[clock.Mono]()
	}
	if e.stepped || e.paused[t.class] {
		t.state = ready
		e.ready = append(e.ready, t)
		return false, false
	}
	e.running[t.class]++
	e.gen++
	return true, false
}
