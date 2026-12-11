package background_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

// closed reports whether c is closed, without waiting.
func closed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// blocker is a task whose first step tells that it began, and waits until
// the test releases it.
type blocker struct {
	began, release chan struct{}
	err            error
}

func newBlocker() *blocker {
	return &blocker{began: make(chan struct{}), release: make(chan struct{})}
}

func (b *blocker) step(context.Context) (background.Next, error) {
	if closed(b.began) {
		return background.Next{}, nil
	}
	close(b.began)
	<-b.release
	return background.Next{}, b.err
}

func TestFreeModeRunsAWokenTaskOnItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: frozen()})
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		if p.runs.Load() != 1 {
			t.Fatalf("the free mode ran %d steps after a wake, want 1", p.runs.Load())
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPauseWaitsForTheStepInFlight(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				b := newBlocker()
				task := ex.Register("blocker", background.Autonomous, b.step, noFailure(t))
				task.Wake()
				ran := make(chan struct{})
				go func() {
					ex.RunUntilQuiet()
					close(ran)
				}()
				<-b.began
				paused := make(chan struct{})
				go func() {
					ex.Pause(background.Autonomous)
					close(paused)
				}()
				synctest.Wait()
				if closed(paused) {
					t.Fatal("Pause returned while a step of its class ran")
				}
				if quiet, _ := ex.Quiet(); quiet {
					t.Fatal("Quiet() = true while a step ran")
				}
				close(b.release)
				synctest.Wait()
				if !closed(paused) || !closed(ran) {
					t.Fatalf("after the step ended, Pause returned: %t, RunUntilQuiet returned: %t", closed(paused), closed(ran))
				}
				task.Wake()
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
				ex.Resume(background.Autonomous)
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"blocker": 1})
				closeTask(t, task)
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestCloseWaitsForTheStepAndReturnsItsError(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				canceled := errors.New("canceled")
				began := make(chan struct{})
				step := func(ctx context.Context) (background.Next, error) {
					close(began)
					<-ctx.Done()
					return background.Next{More: true}, canceled
				}
				task := ex.Register("blocker", background.Maintenance, step, noFailure(t))
				task.Wake()
				go ex.RunUntilQuiet()
				<-began
				var err error
				closeDone := make(chan struct{})
				go func() {
					err = task.Close()
					close(closeDone)
				}()
				synctest.Wait()
				if !closed(closeDone) {
					t.Fatal("Close did not end the step through its context")
				}
				if !errors.Is(err, canceled) {
					t.Fatalf("Close() = %v, want the error of the step, %v", err, canceled)
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestCloseWaitsForAStepThatIgnoresItsContext(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				b := newBlocker()
				task := ex.Register("blocker", background.Maintenance, b.step, noFailure(t))
				task.Wake()
				go ex.RunUntilQuiet()
				<-b.began
				closeDone := make(chan struct{})
				go func() {
					if err := task.Close(); err != nil {
						t.Errorf("close the task: %v", err)
					}
					close(closeDone)
				}()
				synctest.Wait()
				if closed(closeDone) {
					t.Fatal("Close returned while the step ran")
				}
				close(b.release)
				synctest.Wait()
				if !closed(closeDone) {
					t.Fatal("Close did not return after the step ended")
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestFailureFunctionEndsBeforeQuiet(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				broken := errors.New("broken")
				reported, release := make(chan struct{}), make(chan struct{})
				var task *background.Task
				failed := func(err error) {
					if !errors.Is(err, broken) {
						t.Errorf("the failure function got %v, want %v", err, broken)
					}
					close(reported)
					<-release
					if err := task.Close(); err != nil {
						t.Errorf("close the task from its failure function: %v", err)
					}
				}
				task = ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
					return background.Next{}, broken
				}, failed)
				task.Wake()
				quiet := make(chan struct{})
				go func() {
					ex.RunUntilQuiet()
					close(quiet)
				}()
				<-reported
				synctest.Wait()
				if closed(quiet) {
					t.Fatal("RunUntilQuiet returned while the failure function ran")
				}
				close(release)
				synctest.Wait()
				if !closed(quiet) {
					t.Fatal("RunUntilQuiet did not return after the failure function closed the task")
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestRunUntilQuietWaitsForStepsOfOtherGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: frozen(), Stepped: true})
		b := newBlocker()
		task := ex.Register("blocker", background.Maintenance, b.step, noFailure(t))
		task.Wake()
		go ex.Step()
		<-b.began
		quiet := make(chan struct{})
		go func() {
			ex.RunUntilQuiet()
			close(quiet)
		}()
		synctest.Wait()
		if closed(quiet) {
			t.Fatal("RunUntilQuiet returned while another goroutine ran a step")
		}
		close(b.release)
		synctest.Wait()
		if !closed(quiet) {
			t.Fatal("RunUntilQuiet did not return after the step ended")
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestQuietWaitsForTheStages(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				catchUp := make(chan struct{})
				caughtUp := func() <-chan struct{} { return catchUp }
				stage := ex.Stage("apply", func(ctx context.Context) error {
					<-ctx.Done()
					return nil
				}, caughtUp)
				if quiet, _ := ex.Quiet(); quiet {
					t.Fatal("Quiet() = true while the stage was behind")
				}
				quiet := make(chan struct{})
				go func() {
					ex.RunUntilQuiet()
					close(quiet)
				}()
				synctest.Wait()
				if closed(quiet) {
					t.Fatal("RunUntilQuiet returned while the stage was behind")
				}
				close(catchUp)
				synctest.Wait()
				if !closed(quiet) {
					t.Fatal("RunUntilQuiet did not return after the stage caught up")
				}
				if quiet, _ := ex.Quiet(); !quiet {
					t.Fatal("Quiet() = false after the stage caught up")
				}
				if err := stage.Stop(); err != nil {
					t.Fatal(err)
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// chained is a stage of a test that does one unit of work: it waits until
// it gets the unit, and then until the test lets it do the unit. next, when
// not nil, gets a unit from it before its own unit counts as done.
type chained struct {
	got, let, did chan struct{}
	next          *chained
}

func newChained(next *chained) *chained {
	return &chained{got: make(chan struct{}), let: make(chan struct{}), did: make(chan struct{}), next: next}
}

func (c *chained) loop(ctx context.Context) error {
	<-c.got
	<-c.let
	if c.next != nil {
		close(c.next.got)
	}
	close(c.did)
	<-ctx.Done()
	return nil
}

// caughtUp is closed at once while the stage has no unit, and else when it
// did the unit.
func (c *chained) caughtUp() <-chan struct{} {
	if !closed(c.got) {
		none := make(chan struct{})
		close(none)
		return none
	}
	return c.did
}

// A stage can give work to a stage that started before it, which
// RunUntilQuiet waited for already. RunUntilQuiet returns only after that
// work too.
func TestRunUntilQuietWaitsForTheWorkThatALaterStageGives(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: frozen(), Stepped: m.stepped})
				down := newChained(nil)
				up := newChained(down)
				downStage := ex.Stage("down", down.loop, down.caughtUp)
				upStage := ex.Stage("up", up.loop, up.caughtUp)
				close(up.got)
				quiet := make(chan struct{})
				go func() {
					ex.RunUntilQuiet()
					close(quiet)
				}()
				synctest.Wait()
				close(up.let)
				synctest.Wait()
				if closed(quiet) {
					t.Fatal("RunUntilQuiet returned while the stage that started first holds the work that the later stage gave it")
				}
				close(down.let)
				synctest.Wait()
				if !closed(quiet) {
					t.Fatal("RunUntilQuiet did not return after each stage did its work")
				}
				if quiet, _ := ex.Quiet(); !quiet {
					t.Fatal("Quiet() = false after each stage did its work")
				}
				for _, s := range []*background.Stage{upStage, downStage} {
					if err := s.Stop(); err != nil {
						t.Fatal(err)
					}
				}
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestStageThatReturnedIsCaughtUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: frozen()})
		broken := errors.New("broken")
		never := make(chan struct{})
		stage := ex.Stage("apply", func(context.Context) error { return broken }, func() <-chan struct{} { return never })
		synctest.Wait()
		if quiet, _ := ex.Quiet(); !quiet {
			t.Fatal("Quiet() = false with a stage that returned")
		}
		ex.RunUntilQuiet()
		if err := stage.Stop(); !errors.Is(err, broken) {
			t.Fatalf("Stop() = %v, want %v", err, broken)
		}
		if err := stage.Stop(); !errors.Is(err, broken) {
			t.Fatalf("second Stop() = %v, want %v", err, broken)
		}
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStageStopEndsTheContextOfTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: frozen(), Stepped: true})
		began := make(chan struct{})
		stage := ex.Stage("writer", func(ctx context.Context) error {
			close(began)
			<-ctx.Done()
			return ctx.Err()
		}, nil)
		<-began
		if err := stage.Stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Stop() = %v, want the error of the loop, %v", err, context.Canceled)
		}
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestForkJoinCallsEachPartAtTheSameTime(t *testing.T) {
	for _, n := range []int{-1, 0, 1, 2, 5} {
		synctest.Test(t, func(t *testing.T) {
			calls := make([]int, max(n, 0))
			var started sync.WaitGroup
			started.Add(max(n, 0))
			background.ForkJoin(n, func(i int) {
				calls[i]++
				started.Done()
				started.Wait()
			})
			for i, c := range calls {
				if c != 1 {
					t.Fatalf("ForkJoin(%d) called f(%d) %d times", n, i, c)
				}
			}
		})
	}
}

func TestForkJoinWaitsForThePartsWhenTheFirstPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var second atomic.Bool
		var recovered any
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { recovered = recover() }()
			background.ForkJoin(2, func(i int) {
				if i == 0 {
					panic("first")
				}
				<-release
				second.Store(true)
			})
		}()
		synctest.Wait()
		if closed(done) {
			t.Fatal("the panic of f(0) left ForkJoin before f(1) returned")
		}
		close(release)
		synctest.Wait()
		if !closed(done) || recovered != "first" || !second.Load() {
			t.Fatalf("ForkJoin returned: %t, recovered %v, f(1) returned: %t", closed(done), recovered, second.Load())
		}
	})
}

// movingClock is a Virtual that a test advances once, at the start of the
// next timer: as a test does that advances the clock while the goroutine of
// the timer arms the timer, after it read the time.
type movingClock struct {
	*clock.Virtual
	move atomic.Int64
}

func (c *movingClock) moveFirst() {
	if d := c.move.Swap(0); d > 0 {
		if _, err := c.Advance(time.Duration(d)); err != nil {
			panic(err)
		}
	}
}

func (c *movingClock) NewTimer(d time.Duration) clock.Timer {
	c.moveFirst()
	return c.Virtual.NewTimer(d)
}

func (c *movingClock) NewTimerAt(at time.Time) clock.Timer {
	c.moveFirst()
	return c.Virtual.NewTimerAt(at)
}

// TestDeadlineHoldsWhenTheClockMovesWhileTheTimerArms moves the clock to the
// deadline of a task after the goroutine of the timer read the time and
// before its timer starts. The task runs: the timer is for the deadline,
// and not for the duration from the read, which would end after the
// deadline.
func TestDeadlineHoldsWhenTheClockMovesWhileTheTimerArms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &movingClock{Virtual: frozen()}
		ex := background.New(background.Options{Clock: c})
		at := c.Now().Add(time.Minute)
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{At: at}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		c.move.Store(int64(time.Minute))
		task.Wake()
		synctest.Wait()
		if p.runs.Load() != 2 {
			t.Fatalf("the task ran %d steps, want 2: the deadline at the time of the clock did not run it", p.runs.Load())
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
