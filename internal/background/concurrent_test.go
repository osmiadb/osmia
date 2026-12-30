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

// sleep waits for d of the virtual time of the bubble of t, and then until
// each goroutine that the time woke is done.
func sleep(t *testing.T, d time.Duration) {
	t.Helper()
	<-clock.NewElapsedTimer(d).C()
	synctest.Wait()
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
		return background.Idle(), nil
	}
	close(b.began)
	<-b.release
	return background.Idle(), b.err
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
					return background.Now(), canceled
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
					return background.Idle(), broken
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

// settable is a clock that shows the time that the test sets, as the clock
// of the operating system shows after a test of the test-only build stops
// it or sets it back. It counts its reads.
type settable struct {
	at    atomic.Int64
	reads atomic.Int64
}

func (c *settable) set(at time.Time) { c.at.Store(at.UnixNano()) }

func (c *settable) WallNow() clock.Wall {
	c.reads.Add(1)
	return clock.WallOf(time.Unix(0, c.at.Load()).UTC())
}

func (c *settable) MonoNow() clock.Mono { return clock.Real{}.MonoNow() }

// TestAfterRunsOnElapsedTimeWhenTheClockGoesBackAndStops waits for a
// duration of one second in the free mode, and sets the clock back by two
// hours and stops it while the task waits. The task runs when the second
// passed on the monotonic clock, not when the clock reaches the end of the
// duration. While it waits, the executor reads the clock no more, so a clock
// that stands does not make a timer fire again and again. Elapsed follows
// the monotonic clock, not the clock.
func TestAfterRunsOnElapsedTimeWhenTheClockGoesBackAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &settable{}
		start := clock.Real{}.WallNow().Time()
		c.set(start)
		ex := background.New(background.Options{Clock: c})
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.After(time.Second), nil
			}
			return background.Idle(), nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		if p.runs.Load() != 1 {
			t.Fatalf("the task ran %d steps after its wake, want 1", p.runs.Load())
		}
		before := ex.Elapsed()
		c.set(start.Add(-2 * time.Hour))
		reads := c.reads.Load()
		sleep(t, time.Second-time.Millisecond)
		if p.runs.Load() != 1 {
			t.Fatal("the task ran before its second passed")
		}
		if got := c.reads.Load() - reads; got != 0 {
			t.Fatalf("the executor read the clock %d times while the task waited for its duration", got)
		}
		sleep(t, time.Millisecond)
		if p.runs.Load() != 2 {
			t.Fatalf("a second after its step, on a clock that went back and stopped, the task ran %d steps, want 2", p.runs.Load())
		}
		if got := ex.Elapsed() - before; got != time.Second {
			t.Errorf("Elapsed moved by %s in a second of the monotonic clock, on a clock that went back and stopped", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestRunUntilQuietRunsADurationAtOnceAfterVirtualAdvance moves the virtual
// clock past the end of a task's After duration in the free mode. The
// advance wakes the executor and runs the task immediately without waiting on
// real time.
func TestRunUntilQuietRunsADurationAtOnceAfterVirtualAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		began := make(chan struct{})
		release := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		defer releaseOnce()
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.After(time.Minute), nil
			}
			close(began)
			<-release
			return background.Idle(), nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		at := v.WallNow().Time().Add(time.Minute)
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
			t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
		}
		if _, err := v.Advance(time.Minute - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		start := clock.Monotonic()
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		if quiet, _ := ex.Quiet(); quiet {
			t.Fatal("Quiet() = true after the clock passed the end of the duration")
		}
		<-began
		if quiet, _ := ex.Quiet(); quiet {
			t.Fatal("Quiet() = true while step 2 is running")
		}
		releaseOnce()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if got := clock.Monotonic().Sub(start); got != 0 {
			t.Errorf("RunUntilQuiet returned after %s, want at once", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAfterRunsAtOnceOnVirtualAdvance verifies that in free mode, a task
// waiting for After: time.Hour runs at once when a Virtual clock advances by
// 1 hour, both while frozen and while running.
func TestAfterRunsAtOnceOnVirtualAdvance(t *testing.T) {
	for _, freeze := range []bool{false, true} {
		name := "running"
		if freeze {
			name = "frozen"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				if freeze {
					v.Freeze()
				}
				ex := background.New(background.Options{Clock: v})
				p := &probe{next: func(run int64) (background.Next, error) {
					if run == 1 {
						return background.After(time.Hour), nil
					}
					return background.Idle(), nil
				}}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.Wake()
				synctest.Wait()
				if p.runs.Load() != 1 {
					t.Fatalf("after wake, runs = %d, want 1", p.runs.Load())
				}
				begun := clock.Monotonic()
				if _, err := v.Advance(time.Hour); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if p.runs.Load() != 2 {
					t.Fatalf("after Advance(1h), runs = %d, want 2", p.runs.Load())
				}
				if got := clock.Monotonic().Sub(begun); got != 0 {
					t.Errorf("task ran %s after Advance(1h), want at once", got)
				}
				closeTask(t, task)
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// TestAfterKeepsRunningWhileVirtualIsFrozen verifies that freezing a Virtual
// clock does not stop After durations in free mode.
func TestAfterKeepsRunningWhileVirtualIsFrozen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.After(10 * time.Millisecond), nil
			}
			return background.Idle(), nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		if p.runs.Load() != 1 {
			t.Fatalf("after wake, runs = %d, want 1", p.runs.Load())
		}
		w0, m0 := v.WallNow().Time(), v.MonoNow()
		sleep(t, 10*time.Millisecond-time.Nanosecond)
		if p.runs.Load() != 1 {
			t.Fatalf("task ran before 10ms elapsed while frozen: runs = %d", p.runs.Load())
		}
		sleep(t, time.Nanosecond)
		if p.runs.Load() != 2 {
			t.Fatalf("task did not run after 10ms elapsed while frozen: runs = %d, want 2", p.runs.Load())
		}
		if !v.WallNow().Time().Equal(w0) || v.MonoNow().Sub(m0) != 0 {
			t.Fatalf("frozen Virtual moved while After ran: now=%s->%s monoDelta=%s", w0, v.WallNow().Time(), v.MonoNow().Sub(m0))
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestADurationThatPassedDuringAPauseRunsAtResume pauses the class of a task
// that waits for a duration in the free mode. The duration passes during
// the pause, and the task runs at Resume.
func TestADurationThatPassedDuringAPauseRunsAtResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: frozen()})
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.After(time.Second), nil
			}
			return background.Idle(), nil
		}}
		task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		ex.Pause(background.Autonomous)
		sleep(t, time.Minute)
		if p.runs.Load() != 1 {
			t.Fatalf("the paused task ran %d steps, want 1", p.runs.Load())
		}
		ex.Resume(background.Autonomous)
		synctest.Wait()
		if p.runs.Load() != 2 {
			t.Fatalf("after Resume, the task ran %d steps, want 2", p.runs.Load())
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestTheTimerEndsWhenNoTaskWaitsForATime makes a task wait for a duration of
// an hour in the free mode, and then wakes it, closes it, or pauses its class.
// The goroutine of the timer ends then, and not when its timer fires: the
// bubble ends with no goroutine left while the executor is still open.
func TestTheTimerEndsWhenNoTaskWaitsForATime(t *testing.T) {
	ends := map[string]func(ex *background.Executor, task *background.Task){
		"wake":  func(_ *background.Executor, task *background.Task) { task.Wake() },
		"close": func(_ *background.Executor, task *background.Task) { closeTask(t, task) },
		"pause": func(ex *background.Executor, _ *background.Task) { ex.Pause(background.Maintenance) },
	}
	for end, f := range ends {
		t.Run(end, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := frozen()
				ex := background.New(background.Options{Clock: v})
				p := &probe{next: func(run int64) (background.Next, error) {
					if run == 1 {
						return background.After(time.Hour), nil
					}
					return background.Idle(), nil
				}}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.Wake()
				synctest.Wait()
				f(ex, task)
				synctest.Wait()
			})
		})
	}
}

// TestNextUntilDoesNotDriftAcrossConcurrentAdvance forces clock advances
// between a step reading Executor.Elapsed and returning Until, checking
// that both full and partial advances preserve the exact target deadline.
func TestNextUntilDoesNotDriftAcrossConcurrentAdvance(t *testing.T) {
	for _, tc := range []struct {
		name    string
		advance time.Duration
		wantRem time.Duration
	}{
		{name: "full", advance: 25 * time.Minute, wantRem: 0},
		{name: "partial", advance: 10 * time.Minute, wantRem: 15 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: v})
				due := ex.Elapsed() + 25*time.Minute
				entered := make(chan struct{})
				release := make(chan struct{})
				var once sync.Once
				var done atomic.Bool
				var steps atomic.Int64
				task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
					steps.Add(1)
					if ex.Elapsed() < due {
						once.Do(func() {
							close(entered)
							<-release
						})
						return background.Until(due), nil
					}
					done.Store(true)
					return background.Idle(), nil
				}, noFailure(t))
				task.Wake()
				<-entered
				if _, err := v.Advance(tc.advance); err != nil {
					t.Fatal(err)
				}
				close(release)
				ex.RunUntilQuiet()
				if tc.wantRem == 0 {
					if !done.Load() || steps.Load() != 2 {
						t.Fatalf("after full advance: done=%t steps=%d, want true and 2", done.Load(), steps.Load())
					}
				} else {
					if done.Load() || steps.Load() != 1 {
						t.Fatalf("after partial advance: done=%t steps=%d, want false and 1", done.Load(), steps.Load())
					}
					if _, next := ex.Quiet(); next.Sub(v.WallNow().Time()) != tc.wantRem {
						t.Fatalf("Quiet() deadline in %s, want %s", next.Sub(v.WallNow().Time()), tc.wantRem)
					}
					if _, err := v.Advance(tc.wantRem - time.Nanosecond); err != nil {
						t.Fatal(err)
					}
					ex.RunUntilQuiet()
					if done.Load() {
						t.Fatal("task ran 1ns before Until deadline")
					}
					if _, err := v.Advance(time.Nanosecond); err != nil {
						t.Fatal(err)
					}
					ex.RunUntilQuiet()
					if !done.Load() || steps.Load() != 2 {
						t.Fatalf("at exact Until deadline: done=%t steps=%d, want true and 2", done.Load(), steps.Load())
					}
				}
				closeTask(t, task)
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// TestNextUntilInBothModes checks waiting until a future reading and running
// immediately on Until(0) and negative Until at elapsed 0.
func TestNextUntilInBothModes(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		const d = 10 * time.Second
		due := ex.Elapsed() + d
		var runs atomic.Int64
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			switch runs.Add(1) {
			case 1:
				return background.Until(-time.Second), nil
			case 2:
				return background.Until(0), nil
			case 3:
				return background.Until(due), nil
			default:
				return background.Idle(), nil
			}
		}, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 3})
		if _, err := v.Advance(d - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		closeTask(t, task)
	})
}

// TestPastUntilPreservesFrozenVirtualBackoff verifies that an already-elapsed
// Until step preserves waitMono so subsequent short waits still apply the
// frozen-Virtual backoff floor instead of spinning.
func TestPastUntilPreservesFrozenVirtualBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		var steps atomic.Int64
		var done atomic.Bool
		due := v.MonoNow().Add(time.Microsecond)
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			n := steps.Add(1)
			if v.MonoNow().Before(due) {
				if n%2 == 0 {
					return background.Until(ex.Elapsed() - time.Nanosecond), nil
				}
				return background.Until(ex.Elapsed() + time.Microsecond), nil
			}
			done.Store(true)
			return background.Idle(), nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		sleep(t, 100*time.Millisecond)
		if done.Load() {
			t.Fatal("task ran past due while frozen 1us before deadline")
		}
		if got := steps.Load(); got > 40 {
			t.Fatalf("frozen alternating past-Until and 1us Until ran %d steps in 100ms, want <= 40", got)
		}
		begun := clock.Monotonic()
		if _, err := v.Advance(time.Microsecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if !done.Load() {
			t.Fatal("task did not run after Advance(1us)")
		}
		if got := clock.Monotonic().Sub(begun); got != 0 {
			t.Errorf("after Advance(1us), task ran after %s, want immediately", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestNextUntilFrozenVirtualBackoff verifies that repeated Until waits
// at the same frozen monotonic reading apply the backoff floor and still wake
// immediately once Advance reaches the deadline.
func TestNextUntilFrozenVirtualBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		due := v.MonoNow().Add(time.Microsecond)
		var steps atomic.Int64
		var done atomic.Bool
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			steps.Add(1)
			if rem := due.Sub(v.MonoNow()); rem > 0 {
				return background.Until(ex.Elapsed() + rem), nil
			}
			done.Store(true)
			return background.Idle(), nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		sleep(t, 100*time.Millisecond)
		if done.Load() {
			t.Fatal("task ran past due while frozen 1us before deadline")
		}
		if got := steps.Load(); got > 20 {
			t.Fatalf("frozen 1us before due ran %d steps in 100ms, want <= 20", got)
		}
		begun := clock.Monotonic()
		if _, err := v.Advance(time.Microsecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if !done.Load() {
			t.Fatal("task did not run after Advance(1us)")
		}
		if got := clock.Monotonic().Sub(begun); got != 0 {
			t.Errorf("after Advance(1us), task ran after %s, want immediately", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

type advancingMonoClock struct {
	mu       sync.Mutex
	wallBase clock.Wall
	monoBase clock.Mono
	hook     func()
	hookRan  atomic.Bool
}

func newAdvancingMonoClock(wall time.Time) *advancingMonoClock {
	return &advancingMonoClock{
		wallBase: clock.WallOf(wall),
		monoBase: clock.Monotonic(),
	}
}

func (c *advancingMonoClock) armMonoHook(fn func()) {
	c.mu.Lock()
	c.hook = fn
	c.mu.Unlock()
}

func (c *advancingMonoClock) WallNow() clock.Wall {
	return c.wallBase.Add(clock.Monotonic().Sub(c.monoBase))
}

func (c *advancingMonoClock) MonoNow() clock.Mono {
	c.mu.Lock()
	h := c.hook
	c.hook = nil
	c.mu.Unlock()
	if h != nil {
		c.hookRan.Store(true)
		h()
	}
	return clock.Monotonic()
}

// TestNextUntilUsesSingleElapsedSnapshotForQuiet advances time inside
// Clock.MonoNow while waitLocked parks an Until step in free mode. Using a
// single ElapsedSnapshotNow keeps Quiet's deadline aligned with the Until
// deadline instead of shifting it forward by the advance.
func TestNextUntilUsesSingleElapsedSnapshotForQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newAdvancingMonoClock(time.Unix(1_700_000_000, 0).UTC())
		ex := background.New(background.Options{Clock: c})
		// Close on the failure paths too: a task that stays open ends the
		// bubble with a deadlock panic, which stops the whole test binary.
		defer func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		}()
		const (
			waitFor = 25 * time.Minute
			jump    = 10 * time.Minute
		)
		due := ex.Elapsed() + waitFor
		wantAt := c.wallBase.Time().Add(due)
		hookDone := make(chan struct{})
		var steps atomic.Int64
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			if steps.Add(1) == 1 {
				c.armMonoHook(func() {
					<-clock.NewElapsedTimer(jump).C()
					close(hookDone)
				})
				return background.Until(due), nil
			}
			return background.Idle(), nil
		}, noFailure(t))
		defer closeTask(t, task)
		task.Wake()
		<-hookDone
		synctest.Wait()
		if !c.hookRan.Load() {
			t.Fatal("MonoNow hook did not run during waitLocked")
		}
		quiet, next := ex.Quiet()
		if !quiet {
			t.Fatal("Quiet() = false after step 1 parked")
		}
		if !next.Equal(wantAt) {
			t.Fatalf("Quiet() deadline = %s, want %s (delta %s)", next, wantAt, next.Sub(wantAt))
		}
		rem := waitFor - jump
		sleep(t, rem-time.Nanosecond)
		if got := steps.Load(); got != 1 {
			t.Fatalf("task ran %d steps 1ns before Until deadline, want 1", got)
		}
		sleep(t, time.Nanosecond)
		ex.RunUntilQuiet()
		if got := steps.Load(); got != 2 {
			t.Fatalf("task ran %d steps at Until deadline, want 2", got)
		}
	})
}
