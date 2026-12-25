package background

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// Group is a set of tasks that come and go while their owner runs, such as
// one task for each object of the catalog. Its methods are safe for
// concurrent use.
//
// The owner ends one task with Member.Retire, which does not wait, and every
// task with Close, which waits for the last steps of all of them. So the end
// of one task holds no caller that a step of the task can wait for.
type Group struct {
	e *Executor

	// The fields below are guarded by the lock of the executor.
	//
	// members is the number of the tasks of the group in the executor: the
	// registered ones, and the retired ones whose last step runs.
	members int
	// closing is true once Close began, and err holds the errors of the last
	// steps that ended after that.
	closing bool
	err     error
}

// Member is a task of a Group. It has no method that waits for a step of the
// task: only Close of the group waits.
type Member struct{ t *Task }

// NewGroup returns a group with no task.
func (e *Executor) NewGroup() *Group { return &Group{e: e} }

// Register registers a task of the group, as Executor.Register does. It
// panics also when Close of the group began.
func (g *Group) Register(name string, class Class, step Step, failed func(error)) Member {
	return Member{t: g.e.register(g, name, class, step, failed)}
}

// Wake tells the task that it has work, as Task.Wake does. A wake of a
// retired task does nothing.
func (m Member) Wake() { m.t.Wake() }

// Retire starts no more steps of the task, cancels the context of its steps,
// and does not wait for the step in flight. The executor removes the task
// after that step, or at once when no step runs. When that step fails for
// another reason than the end of its context, the executor calls the failure
// function of the task. A step of the task can call Retire, and Retire of a
// retired task does nothing.
func (m Member) Retire() {
	e := m.t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	e.retireLocked(m.t)
}

// Close retires each task of the group, and returns after the last step of
// each task of the group ended, also of those that Retire ended before. It
// returns the errors of the steps that ended while it waited, but not the
// end of their contexts. A step of a task of the group must not call it,
// because Close would wait for that step.
func (g *Group) Close() error {
	e := g.e
	e.mu.Lock()
	defer e.mu.Unlock()
	g.closing = true
	for _, t := range slices.Clone(e.tasks) {
		if t.group == g {
			e.retireLocked(t)
		}
	}
	for g.members > 0 {
		e.cond.Wait()
	}
	err := g.err
	g.err = nil
	return err
}

// addLocked counts t as a task of the group. The caller holds the lock of
// the executor.
func (g *Group) addLocked(t *Task) {
	if g.closing {
		t.cancel()
		// Precondition: callers register tasks only before closing the group.
		panic(fmt.Sprintf("register the background task %q: its group is closed", t.name))
	}
	g.members++
}

// retireLocked is Retire of the task t of a group. The caller holds the lock
// of e.
func (e *Executor) retireLocked(t *Task) {
	if t.closing {
		return
	}
	t.closing = true
	t.cancel()
	if t.state != running {
		t.group.removeLocked(t)
	}
}

// endLocked removes the retired task t after its last step, which returned
// err. It reports whether the caller reports err to the failure function of
// t: Close of the group returns the errors of the steps for which it waits.
// The caller holds the lock of the executor.
func (g *Group) endLocked(t *Task, err error) (report bool) {
	g.removeLocked(t)
	switch {
	case err == nil, errors.Is(err, context.Canceled):
		return false
	case g.closing:
		g.err = errors.Join(g.err, fmt.Errorf("end the background task %s: %w", t.name, err))
		return false
	}
	g.e.reporting++
	return true
}

// removeLocked removes t from the executor and from the group. The caller
// holds the lock of the executor.
func (g *Group) removeLocked(t *Task) {
	g.members--
	g.e.removeLocked(t)
}
