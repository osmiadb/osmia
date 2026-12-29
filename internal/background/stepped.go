package background

import (
	"fmt"
	"slices"
	"time"
)

// Step runs one step of a task that can run now, on the goroutine of the
// caller, and returns the name of the task. It returns false when no task
// can run. When the step returns an error, Step calls the failure function
// of the task before it returns. Step panics in the free mode, where the
// executor runs the steps itself.
func (e *Executor) Step() (string, bool) {
	if !e.stepped {
		// Precondition: callers invoke Step only on a stepped-mode executor.
		panic("step the background executor: the executor runs in the free mode, which runs the steps itself")
	}
	t := e.take()
	if t == nil {
		return "", false
	}
	t.awake.Swap(false)
	next, err := t.step(t.ctx)
	e.mu.Lock()
	_, report := e.endStepLocked(t, next, err)
	e.mu.Unlock()
	if report {
		e.report(t, err)
	}
	return t.name, true
}

// take picks a task that can run now, and marks it running. It returns nil
// when no task can run.
func (e *Executor) take() *task {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.takeLocked(e.clock.Now())
}

// takeLocked picks a task that can run at now, and marks it running. It
// returns nil when no task can run. The caller holds mu.
func (e *Executor) takeLocked(now time.Time) *task {
	e.fireDueLocked(now)
	var can []int
	for i, t := range e.ready {
		if !e.paused[t.class] {
			can = append(can, i)
		}
	}
	if len(can) == 0 {
		return nil
	}
	k := 0
	if e.pick != nil {
		names := make([]string, len(can))
		for j, i := range can {
			names[j] = e.ready[i].name
		}
		k = e.pick(names)
		if k < 0 || k >= len(can) {
			// Precondition: caller-supplied Pick returns an index in [0, len(names)).
			panic(fmt.Sprintf("step the background executor: the function Pick returned %d for %d tasks", k, len(can)))
		}
	}
	t := e.ready[can[k]]
	e.ready = slices.Delete(e.ready, can[k], can[k]+1)
	t.state = running
	e.running[t.class]++
	e.gen++
	return t
}

// RunUntilQuiet returns when the executor is quiet, and returns the number
// of the steps that ended since the last return of RunUntilQuiet, by the
// name of the task. So it counts the same in both modes, also the steps
// that the free mode ran before the call. The steps of tasks with the same
// name add up. In the stepped mode, it runs the steps
// on the goroutine of the caller. In both modes, it waits for the stages to
// catch up, and for the steps that other goroutines run. A stage can give
// work to a stage that RunUntilQuiet waited for before it, as the writer of
// a log gives entries to the loop that applies them, so RunUntilQuiet waits
// again until it finds each stage caught up after the waits. A task that
// always has work keeps it from returning. A step must not call it, because
// it would wait for that step.
func (e *Executor) RunUntilQuiet() map[string]int {
	for {
		if e.stepped {
			if _, ok := e.Step(); ok {
				continue
			}
		}
		e.mu.Lock()
		if !e.waitTasksLocked() {
			e.mu.Unlock()
			continue
		}
		gen := e.gen
		stages := slices.Clone(e.stages)
		e.mu.Unlock()
		for _, s := range stages {
			s.wait()
		}
		if slices.ContainsFunc(stages, func(s *Stage) bool { return !s.caughtUpNow() }) {
			continue
		}
		e.mu.Lock()
		if e.gen == gen && e.tasksQuietLocked(e.clock.Now()) {
			ran := e.steps
			e.steps = make(map[string]int)
			e.mu.Unlock()
			return ran
		}
		e.mu.Unlock()
	}
}

// waitTasksLocked waits until no step runs and no task can run, and then
// returns true. In the stepped mode, it returns false once a task can run,
// for the caller to run it. The caller holds mu.
func (e *Executor) waitTasksLocked() bool {
	for {
		now := e.clock.Now()
		if e.tasksQuietLocked(now) {
			return true
		}
		if e.stepped && e.canTakeLocked(now) {
			return false
		}
		e.cond.Wait()
	}
}

// canTakeLocked reports whether a task can run at now, in the stepped mode.
// The caller holds mu.
func (e *Executor) canTakeLocked(now time.Time) bool {
	mono := e.clock.MonoNow()
	for c := range classCount {
		if !e.paused[c] && (e.waiting[c].dueAt(now) || e.monoWaiting[c].dueAt(mono)) {
			return true
		}
	}
	for _, t := range e.ready {
		if !e.paused[t.class] {
			return true
		}
	}
	return false
}
