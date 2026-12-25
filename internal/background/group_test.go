package background_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// call runs f on another goroutine. The channel closes after f returned.
func call(f func()) chan struct{} {
	done := make(chan struct{})
	testworkers.Start(1, func(int) error {
		defer close(done)
		f()
		return nil
	})
	return done
}

// inFlight wakes m, whose step b is, and returns after the step began. The
// step runs on another goroutine in both modes.
func inFlight(ex *background.Executor, m background.Member, b *blocker) {
	m.Wake()
	call(func() { ex.RunUntilQuiet() })
	<-b.began
}

// Retire returns while the step runs, and ends the context of the step. The
// task runs no more steps, and Close of the group returns after the step.
func TestRetireDoesNotWaitForTheStepAndCloseOfTheGroupDoes(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		g := ex.NewGroup()
		b := newBlocker()
		steps := 0
		var stepCtx context.Context
		m := g.Register("blocker", background.Maintenance, func(ctx context.Context) (background.Next, error) {
			steps++
			stepCtx = ctx
			_, err := b.step(ctx)
			return background.Next{More: true}, err
		}, noFailure(t))
		inFlight(ex, m, b)
		if stepCtx.Err() != nil {
			t.Fatal("the context of the step ended before Retire")
		}
		retired := call(m.Retire)
		synctest.Wait()
		waited := !closed(retired)
		if stepCtx.Err() == nil {
			t.Error("Retire did not end the context of the step in flight")
		}
		var err error
		done := call(func() { err = g.Close() })
		synctest.Wait()
		if closed(done) {
			t.Error("Close of the group returned while the step of a retired task ran")
		}
		if cerr := ex.Close(); cerr == nil || !strings.Contains(cerr.Error(), "task blocker") {
			t.Errorf("Close of the executor while the last step runs = %v, want an error that names the task", cerr)
		}
		m.Wake()
		close(b.release)
		<-retired
		<-done
		if waited {
			t.Error("Retire waited for the step in flight")
		}
		if err != nil {
			t.Errorf("close the group: %v", err)
		}
		m.Wake()
		ex.RunUntilQuiet()
		if steps != 1 {
			t.Errorf("the task ran %d steps, want no step after Retire", steps)
		}
	})
}

// Retire removes at once a task of which no step runs, whatever it waits for,
// so the executor closes without a Close of the group.
func TestRetireRemovesATaskWithNoStepInFlight(t *testing.T) {
	for _, c := range []struct {
		name   string
		next   background.Next
		err    error
		paused bool
		steps  int64
	}{
		{name: "idle", steps: 1},
		{name: "ready", paused: true},
		{name: "waiting", next: background.Next{At: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)}, steps: 1},
		{name: "elapsing", next: background.Next{After: time.Hour}, steps: 1},
		{name: "failed", err: errors.New("broken"), steps: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
				p := &probe{next: func(int64) (background.Next, error) { return c.next, c.err }}
				failures := 0
				m := ex.NewGroup().Register("probe", background.Maintenance, p.step, func(error) { failures++ })
				if c.paused {
					ex.Pause(background.Maintenance)
				}
				m.Wake()
				ex.RunUntilQuiet()
				m.Retire()
				m.Retire()
				if c.paused {
					ex.Resume(background.Maintenance)
				}
				if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
					t.Errorf("Quiet() after Retire = %t, %s, want true and no deadline", quiet, next)
				}
				m.Wake()
				ex.RunUntilQuiet()
				if got := p.runs.Load(); got != c.steps {
					t.Errorf("the task ran %d steps, want %d", got, c.steps)
				}
				if want := map[bool]int{true: 1}[c.err != nil]; failures != want {
					t.Errorf("the failure function ran %d times, want %d", failures, want)
				}
			})
		})
	}
}

// A step can retire its own task, and it is the last one.
func TestAStepRetiresItsOwnTask(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		g := ex.NewGroup()
		var m background.Member
		steps := 0
		m = g.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			steps++
			m.Retire()
			return background.Next{More: true}, nil
		}, noFailure(t))
		m.Wake()
		ex.RunUntilQuiet()
		if steps != 1 {
			t.Errorf("the task ran %d steps, want 1", steps)
		}
	})
}

// The error of the last step of a retired task goes to the failure function,
// or to Close of the group when Close waits for the step. The end of its
// context is no failure.
func TestTheErrorOfTheLastStepOfARetiredTask(t *testing.T) {
	broken := errors.New("broken")
	for _, c := range []struct {
		name             string
		err              error
		close            bool
		reported, closes bool
	}{
		{name: "a failure before the close of the group", err: broken, reported: true},
		{name: "a failure during the close of the group", err: broken, close: true, closes: true},
		{name: "a cancel before the close of the group", err: fmt.Errorf("commit: %w", context.Canceled)},
		{name: "a cancel during the close of the group", err: fmt.Errorf("commit: %w", context.Canceled), close: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
				g := ex.NewGroup()
				b := newBlocker()
				b.err = c.err
				var reports []error
				m := g.Register("blocker", background.Maintenance, b.step, func(err error) { reports = append(reports, err) })
				inFlight(ex, m, b)
				m.Retire()
				var err error
				closeGroup := func() { err = g.Close() }
				if c.close {
					done := call(closeGroup)
					synctest.Wait()
					close(b.release)
					<-done
				} else {
					close(b.release)
					synctest.Wait()
					closeGroup()
				}
				if reported := len(reports) == 1 && errors.Is(reports[0], broken); reported != c.reported || !reported && len(reports) != 0 {
					t.Errorf("the failure function got %v, want the failure: %t", reports, c.reported)
				}
				if closes := errors.Is(err, broken) && strings.Contains(err.Error(), "blocker"); closes != c.closes || !closes && err != nil {
					t.Errorf("Close of the group = %v, want the failure with the name of the task: %t", err, c.closes)
				}
			})
		})
	}
}

// Close of a group ends only the tasks of the group, and a closed group takes
// no more tasks.
func TestCloseOfAGroupEndsOnlyItsTasks(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		g, others := ex.NewGroup(), ex.NewGroup()
		one, two, other, single := &probe{}, &probe{}, &probe{}, &probe{}
		m1 := g.Register("one", background.Maintenance, one.step, noFailure(t))
		mo := others.Register("other", background.Maintenance, other.step, noFailure(t))
		m2 := g.Register("two", background.Maintenance, two.step, noFailure(t))
		task := ex.Register("single", background.Maintenance, single.step, noFailure(t))
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		m1.Wake()
		m2.Wake()
		mo.Wake()
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"other": 1, "single": 1})
		func() {
			defer func() {
				if r, ok := recover().(string); !ok || !strings.Contains(r, "its group is closed") {
					t.Errorf("Register on a closed group panicked with %q", r)
				}
			}()
			g.Register("late", background.Maintenance, one.step, noFailure(t))
		}()
		closeTask(t, task)
		if err := others.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// Close of a group and Close of the executor both wait until the failure
// function of a group task returns, whether the task retired before failing or
// failed before Close began.
func TestCloseWaitsForTheFailureFunctionOfAGroupTask(t *testing.T) {
	broken := errors.New("broken")
	for _, tc := range []struct {
		name   string
		retire bool
	}{
		{name: "retired before failure", retire: true},
		{name: "failed before close", retire: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
				g := ex.NewGroup()
				b := newBlocker()
				b.err = broken
				inFailed, releaseFailed := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseFailed) })
				defer release()
				var reports []error
				m := g.Register("blocker", background.Maintenance, b.step, func(err error) {
					close(inFailed)
					<-releaseFailed
					reports = append(reports, err)
				})
				inFlight(ex, m, b)
				if tc.retire {
					m.Retire()
				}
				close(b.release)
				<-inFailed

				var groupErr error
				groupClosed := call(func() { groupErr = g.Close() })
				synctest.Wait()
				if closed(groupClosed) {
					t.Error("Close of the group returned while the failure function ran")
				}

				var exErr error
				exClosed := call(func() { exErr = ex.Close() })
				synctest.Wait()
				if closed(exClosed) {
					t.Error("Close of the executor returned while the failure function ran")
				}

				release()
				synctest.Wait()
				if !closed(groupClosed) || !closed(exClosed) {
					t.Fatalf("after the failure function returned, Group.Close returned: %t, Executor.Close returned: %t", closed(groupClosed), closed(exClosed))
				}
				<-groupClosed
				<-exClosed
				if groupErr != nil {
					t.Errorf("close the group: %v", groupErr)
				}
				if exErr != nil {
					t.Errorf("close the executor: %v", exErr)
				}
				if len(reports) != 1 || !errors.Is(reports[0], broken) {
					t.Errorf("the failure function got %v, want one %v", reports, broken)
				}
			})
		})
	}
}

// Close of the executor waits until the failure function of a single task
// returns, even after the failure function closed the task itself.
func TestExecutorCloseWaitsForTheFailureFunctionOfASingleTask(t *testing.T) {
	broken := errors.New("broken")
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		inFailed, releaseFailed := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseFailed) })
		defer release()
		var task *background.Task
		var reports []error
		task = ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			return background.Next{}, broken
		}, func(err error) {
			if cerr := task.Close(); cerr != nil {
				t.Errorf("close the task from its failure function: %v", cerr)
			}
			close(inFailed)
			<-releaseFailed
			reports = append(reports, err)
		})
		task.Wake()
		call(func() { ex.RunUntilQuiet() })
		<-inFailed

		var exErr error
		exClosed := call(func() { exErr = ex.Close() })
		synctest.Wait()
		if closed(exClosed) {
			t.Error("Close of the executor returned while the failure function ran")
		}

		release()
		synctest.Wait()
		if !closed(exClosed) {
			t.Fatal("Close of the executor did not return after the failure function returned")
		}
		<-exClosed
		if exErr != nil {
			t.Errorf("close the executor: %v", exErr)
		}
		if len(reports) != 1 || !errors.Is(reports[0], broken) {
			t.Errorf("the failure function got %v, want one %v", reports, broken)
		}
	})
}

// Close of a group removes its waiting tasks in a deterministic order so
// surviving tasks with equal deadlines run in the same order across runs.
func TestGroupCloseRetiresInDeterministicOrder(t *testing.T) {
	const pairs = 6
	wantNames := make([]string, pairs)
	for i := range pairs {
		wantNames[i] = fmt.Sprintf("s%d", i)
	}
	var want []string
	for iter := range 200 {
		v := frozen()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		g := ex.NewGroup()
		at := v.Now().Add(10 * time.Second)
		armOnce := func() background.Step {
			p := &probe{next: func(run int64) (background.Next, error) {
				if run == 1 {
					return background.Next{At: at}, nil
				}
				return background.Next{}, nil
			}}
			return p.step
		}
		singles := make([]*background.Task, pairs)
		for i := range pairs {
			m := g.Register(fmt.Sprintf("g%d", i), background.Maintenance, armOnce(), noFailure(t))
			s := ex.Register(wantNames[i], background.Maintenance, armOnce(), noFailure(t))
			singles[i] = s
			m.Wake()
			s.Wake()
		}
		ex.RunUntilQuiet()
		if err := g.Close(); err != nil {
			t.Fatalf("iteration %d: close the group: %v", iter, err)
		}
		if _, err := v.Advance(10 * time.Second); err != nil {
			t.Fatalf("iteration %d: advance the clock: %v", iter, err)
		}
		var order []string
		for {
			name, ok := ex.Step()
			if !ok {
				break
			}
			order = append(order, name)
		}
		for _, s := range singles {
			closeTask(t, s)
		}
		if err := ex.Close(); err != nil {
			t.Fatalf("iteration %d: close the executor: %v", iter, err)
		}
		if !slices.Equal(slices.Sorted(slices.Values(order)), wantNames) {
			t.Fatalf("iteration %d: Step ran %v, want tasks %v", iter, order, wantNames)
		}
		if iter == 0 {
			want = order
			continue
		}
		if !slices.Equal(order, want) {
			t.Fatalf("iteration %d: Step ran %v, want %v from iteration 0", iter, order, want)
		}
	}
}
