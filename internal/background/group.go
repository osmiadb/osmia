package background

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Group is a set of tasks that come and go while their owner runs, such as
// one task for each object of the catalog. Its methods are safe for
// concurrent use.
//
// The owner ends one task with Member.Retire, which does not wait, and every
// task with Close, which waits for the last steps and running failure
// functions of all of them. So the end of one task holds no caller that a step
// of the task can wait for.
type Group struct {
	e *Executor

	// The fields below are guarded by the lock of the executor.
	//
	// members holds the tasks of the group in the executor: the registered
	// ones, and the retired ones whose last step runs, mapped to their
	// registration sequence number.
	members map[*task]uint64
	// nextSeq is the sequence number assigned to the next registered task.
	nextSeq uint64
	// reporting is the number of the failed steps of the group whose failure
	// function runs.
	reporting int
	// closing is true once Close began, and err holds the errors of the last
	// steps that ended after that.
	closing bool
	err     error
}

// Member is a task of a Group. It has no method that waits for a step of the
// task: only Close of the group waits.
type Member struct {
	g *Group
	t *task
}

// NewGroup returns a group with no task.
func (e *Executor) NewGroup() *Group {
	return &Group{e: e, members: map[*task]uint64{}}
}

// Register registers a task of the group, as Executor.Register does. It
// panics also when Close of the group began.
func (g *Group) Register(name string, class Class, step Step, failed func(error)) Member {
	return Member{g: g, t: g.e.register(g, name, class, step, failed)}
}

// Wake tells the task that it has work, as Task.Wake does. A wake of a
// retired task does nothing.
func (m Member) Wake() { m.t.wake() }

// Retire starts no more steps of the task, cancels the context of its steps,
// and does not wait for the step in flight. The executor removes the task
// after that step, or at once when no step runs. When that step fails for
// another reason than the end of its context, the executor calls the failure
// function of the task. A step of the task can call Retire, and Retire of a
// retired task does nothing.
func (m Member) Retire() {
	e := m.g.e
	e.mu.Lock()
	defer e.mu.Unlock()
	m.g.retireLocked(m.t)
}

// Close retires each task of the group, and returns after the last step and
// any running failure function of each task of the group ended, also of those
// that Retire ended before. It returns the errors of the steps that ended
// while it waited, but not the end of their contexts. Neither a step nor a
// failure function of a task of the group may call Close of the group,
// because Close would wait for it.
func (g *Group) Close() error {
	e := g.e
	e.mu.Lock()
	defer e.mu.Unlock()
	g.closing = true
	// Retire in registration order so removing waiting tasks from the
	// executor heap leaves surviving tasks with equal deadlines in a
	// deterministic order.
	tasks := slices.SortedFunc(maps.Keys(g.members), func(a, b *task) int {
		return cmp.Compare(g.members[a], g.members[b])
	})
	for _, t := range tasks {
		g.retireLocked(t)
	}
	for len(g.members) > 0 || g.reporting > 0 {
		e.cond.Wait()
	}
	err := g.err
	g.err = nil
	return err
}

// addLocked records t as a task of the group. The caller holds the lock of
// the executor.
func (g *Group) addLocked(t *task) {
	if g.closing {
		t.cancel()
		// Precondition: callers register tasks only before closing the group.
		panic(fmt.Sprintf("register the background task %q: its group is closed", t.name))
	}
	g.nextSeq++
	g.members[t] = g.nextSeq
}

// retireLocked is Retire of the task t of g. The caller holds the lock of
// the executor.
func (g *Group) retireLocked(t *task) {
	if t.closing {
		return
	}
	t.closing = true
	t.cancel()
	if t.state != running {
		g.removeLocked(t)
	}
}

// endClosingLocked removes the retired task t after its last step, which
// returned err. It reports whether the caller reports err to the failure
// function of t: Close of the group returns the errors of the steps for which
// it waits. The caller holds the lock of the executor.
func (g *Group) endClosingLocked(t *task, err error) (report bool) {
	g.removeLocked(t)
	switch {
	case err == nil, errors.Is(err, context.Canceled):
		return false
	case g.closing:
		g.err = errors.Join(g.err, fmt.Errorf("end the background task %s: %w", t.name, err))
		return false
	}
	return true
}

func (g *Group) beginReportLocked() { g.reporting++ }

func (g *Group) endReportLocked() { g.reporting-- }

// removeLocked removes t from the group and from the executor. The caller
// holds the lock of the executor.
func (g *Group) removeLocked(t *task) {
	delete(g.members, t)
	g.e.removeLocked(t)
}
