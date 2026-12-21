package background

import (
	"context"
	"fmt"
)

// Stage is a loop that an executor runs on a goroutine, as Executor.Stage
// starts it.
type Stage struct {
	e        *Executor
	name     string
	caughtUp func() <-chan struct{}
	cancel   context.CancelFunc
	// done is closed when the loop returned, and err is what it returned.
	done chan struct{}
	err  error
	// slot is the place of the stage in the stages of the executor, or -1
	// after Stop removed it. The lock of the executor guards it.
	slot int
}

// Stage starts loop on a goroutine, in both modes, and returns the stage.
// The context of loop ends at Stop. caughtUp returns a channel that is
// closed once the stage did the work that it had when caughtUp was called.
// The executor is not quiet while that channel is open. A stage that gives
// work to another stage gives it before its own channel closes, so that the
// executor sees the work in one of the two. A nil caughtUp means
// that the stage never holds work that quiet waits for. A stage that
// returned holds no work. Stage panics on a closed executor, and when loop
// is nil.
func (e *Executor) Stage(name string, loop func(ctx context.Context) error, caughtUp func() <-chan struct{}) *Stage {
	if loop == nil {
		// Precondition: callers supply a non-nil loop function.
		panic(fmt.Sprintf("start the background stage %q: the loop must not be nil", name))
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Stage{e: e, name: name, caughtUp: caughtUp, cancel: cancel, done: make(chan struct{})}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		// Precondition: callers start stages only before closing the executor.
		panic(fmt.Sprintf("start the background stage %q: the executor is closed", name))
	}
	s.slot = len(e.stages)
	e.stages = append(e.stages, s)
	e.mu.Unlock()
	//detcheck:allow the goroutine of a background stage, which Stop joins
	go func() {
		s.err = loop(ctx)
		close(s.done)
	}()
	return s
}

// Stop ends the context of the loop, waits until the loop returned, removes
// the stage from the executor, and returns the error of the loop. Stop of a
// stopped stage returns that error again.
func (s *Stage) Stop() error {
	s.cancel()
	<-s.done
	e := s.e
	e.mu.Lock()
	if s.slot >= 0 {
		last := e.stages[len(e.stages)-1]
		e.stages[s.slot], last.slot = last, s.slot
		e.stages[len(e.stages)-1] = nil
		e.stages = e.stages[:len(e.stages)-1]
		s.slot = -1
	}
	e.cond.Broadcast()
	e.mu.Unlock()
	return s.err
}

// caughtUpNow reports whether the stage holds no work now.
func (s *Stage) caughtUpNow() bool {
	if s.caughtUp == nil {
		return true
	}
	//detcheck:allow non-blocking check whether the stage caught up or returned
	select {
	case <-s.caughtUp():
		return true
	case <-s.done:
		return true
	default:
		return false
	}
}

// wait waits until the stage did the work that it holds now, or returned.
func (s *Stage) wait() {
	if s.caughtUp == nil {
		return
	}
	//detcheck:allow wait until the stage caught up or returned
	select {
	case <-s.caughtUp():
	case <-s.done:
	}
}
