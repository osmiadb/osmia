package background_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

// modes are the two modes of the executor, for the tests that check a rule
// in both.
var modes = []struct {
	name    string
	stepped bool
}{{"stepped", true}, {"free", false}}

// probe is a task whose step counts its runs, and returns what next returns
// for the run with that number, from 1.
type probe struct {
	runs atomic.Int64
	next func(run int64) (background.Next, error)
}

func (p *probe) step(context.Context) (background.Next, error) {
	n := p.runs.Add(1)
	if p.next == nil {
		return background.Next{}, nil
	}
	return p.next(n)
}

// noFailure is the failure function of a task whose steps must not fail.
func noFailure(t *testing.T) func(error) {
	return func(err error) { t.Errorf("a step failed: %v", err) }
}

// frozen returns a virtual clock that moves only when the test advances it.
func frozen() *clock.Virtual {
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	return v
}

// inBoth runs f in a bubble for each mode, with an executor on a frozen
// virtual clock, and closes the executor after f.
func inBoth(t *testing.T, f func(t *testing.T, ex *background.Executor, v *clock.Virtual)) {
	t.Helper()
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := frozen()
				ex := background.New(background.Options{Clock: v, Stepped: m.stepped})
				f(t, ex, v)
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// closeTask closes task, and fails the test on an error.
func closeTask(t *testing.T, task *background.Task) {
	t.Helper()
	if err := task.Close(); err != nil {
		t.Fatalf("close the task: %v", err)
	}
}

// wantSteps checks the counts of RunUntilQuiet.
func wantSteps(t *testing.T, got map[string]int, want map[string]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("RunUntilQuiet() = %v, want %v", got, want)
	}
	for name, n := range want {
		if got[name] != n {
			t.Fatalf("RunUntilQuiet() = %v, want %v", got, want)
		}
	}
}

func TestRegisteredTaskWaitsForAWake(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
		}
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		closeTask(t, task)
	})
}

func TestWakesDuringAPauseMakeOneStep(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		p := &probe{}
		task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
		ex.Pause(background.Autonomous)
		for range 3 {
			task.Wake()
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		ex.Resume(background.Autonomous)
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		closeTask(t, task)
	})
}

func TestWakeDuringAStepRunsOneMoreStep(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		var task *background.Task
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				task.Wake()
				task.Wake()
			}
			return background.Next{}, nil
		}}
		task = ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
		closeTask(t, task)
	})
}

func TestMoreRunsTheNextStepAtOnce(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		p := &probe{next: func(run int64) (background.Next, error) {
			return background.Next{More: run < 3}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 3})
		closeTask(t, task)
	})
}

func TestDeadlineRunsTheTaskOnTheVirtualClock(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		at := v.Now().Add(10 * time.Second)
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{At: at}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
			t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
		}
		if _, err := v.Advance(10*time.Second - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
		}
		closeTask(t, task)
	})
}

func TestEarlierDeadlineRunsFirst(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		start := v.Now()
		var order []string
		register := func(name string, after time.Duration) *background.Task {
			p := &probe{next: func(run int64) (background.Next, error) {
				if run == 1 {
					return background.Next{At: start.Add(after)}, nil
				}
				order = append(order, name)
				return background.Next{}, nil
			}}
			return ex.Register(name, background.Maintenance, p.step, noFailure(t))
		}
		late := register("late", 10*time.Second)
		late.Wake()
		ex.RunUntilQuiet()
		early := register("early", 5*time.Second)
		early.Wake()
		ex.RunUntilQuiet()
		if _, next := ex.Quiet(); !next.Equal(start.Add(5 * time.Second)) {
			t.Fatalf("the earliest deadline is %s, want %s", next, start.Add(5*time.Second))
		}
		if _, err := v.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"early": 1})
		if _, err := v.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"late": 1})
		if !slices.Equal(order, []string{"early", "late"}) {
			t.Fatalf("the tasks ran in the order %v, want early, late", order)
		}
		closeTask(t, early)
		closeTask(t, late)
	})
}

func TestDeadlineThatCameIsNow(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{At: v.Now().Add(-time.Second)}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
		closeTask(t, task)
	})
}

func TestWakeBeforeTheDeadlineRunsTheTaskNow(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		at := v.Now().Add(time.Hour)
		p := &probe{next: func(int64) (background.Next, error) { return background.Next{At: at}, nil }}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		ex.RunUntilQuiet()
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if _, next := ex.Quiet(); !next.Equal(at) {
			t.Fatalf("the earliest deadline is %s, want %s", next, at)
		}
		closeTask(t, task)
	})
}

// TestAfterRunsTheTaskWhenTheClockPassesItInTheSteppedMode waits for a
// duration in the stepped mode, which measures it on the clock, as Elapsed
// does: the task runs when the clock passed the duration after its step.
func TestAfterRunsTheTaskWhenTheClockPassesItInTheSteppedMode(t *testing.T) {
	v := frozen()
	ex := background.New(background.Options{Clock: v, Stepped: true})
	p := &probe{next: func(run int64) (background.Next, error) {
		if run == 1 {
			return background.Next{After: 10 * time.Second}, nil
		}
		return background.Next{}, nil
	}}
	task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
	task.Wake()
	wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
	at := v.Now().Add(10 * time.Second)
	if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
		t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
	}
	before := ex.Elapsed()
	if _, err := v.Advance(10*time.Second - time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
	if got := ex.Elapsed() - before; got != 10*time.Second-time.Nanosecond {
		t.Fatalf("Elapsed moved by %s while the clock moved by 10s less 1ns", got)
	}
	if _, err := v.Advance(time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
	closeTask(t, task)
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAStepTakesMoreThenAtThenAfter returns two kinds of time at once from
// a step. More wins over At, and At over After.
func TestAStepTakesMoreThenAtThenAfter(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		at := v.Now().Add(time.Hour)
		p := &probe{next: func(run int64) (background.Next, error) {
			switch run {
			case 1:
				return background.Next{More: true, At: at, After: time.Hour}, nil
			case 2:
				return background.Next{At: at, After: time.Minute}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
			t.Fatalf("Quiet() = %t, %s, want true and the deadline %s of At", quiet, next, at)
		}
		closeTask(t, task)
	})
}

// TestWakeBeforeTheEndOfADurationRunsTheTaskNow wakes a task that waits for
// a duration. Its step runs at once, and its duration no longer counts.
func TestWakeBeforeTheEndOfADurationRunsTheTaskNow(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{After: time.Hour}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
		}
		closeTask(t, task)
	})
}

func TestStepsOfTasksWithOneNameAddUp(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		a := ex.Register("same", background.Maintenance, (&probe{}).step, noFailure(t))
		b := ex.Register("same", background.Autonomous, (&probe{}).step, noFailure(t))
		a.Wake()
		b.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"same": 2})
		closeTask(t, a)
		closeTask(t, b)
	})
}

// TestPauseStopsOnlyItsClass checks each class: a pause of it stops its
// tasks, keeps their wakes and deadlines out of quiet, and leaves the tasks
// of the other class running.
func TestPauseStopsOnlyItsClass(t *testing.T) {
	classes := []background.Class{background.Autonomous, background.Maintenance}
	for _, paused := range classes {
		t.Run(paused.String(), func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
				start := v.Now()
				other := classes[1-int(paused)]
				// The deadline of the paused class comes first, so that a
				// deadline of a paused class in the earliest one shows.
				deadline := map[background.Class]time.Time{paused: start.Add(time.Minute), other: start.Add(2 * time.Minute)}
				var tasks []*background.Task
				for _, c := range classes {
					p := &probe{next: func(run int64) (background.Next, error) {
						if run == 1 {
							return background.Next{At: deadline[c]}, nil
						}
						return background.Next{}, nil
					}}
					tasks = append(tasks, ex.Register(c.String(), c, p.step, noFailure(t)))
				}
				for _, task := range tasks {
					task.Wake()
				}
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"autonomous": 1, "maintenance": 1})
				ex.Pause(paused)
				if quiet, next := ex.Quiet(); !quiet || !next.Equal(deadline[other]) {
					t.Fatalf("Quiet() during the pause = %t, %s, want true and %s, the deadline of the class that runs", quiet, next, deadline[other])
				}
				if _, err := v.Advance(time.Minute); err != nil {
					t.Fatal(err)
				}
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
				if _, err := v.Advance(time.Minute); err != nil {
					t.Fatal(err)
				}
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{other.String(): 1})
				for _, task := range tasks {
					task.Wake()
				}
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{other.String(): 1})
				ex.Resume(paused)
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{paused.String(): 1})
				for _, task := range tasks {
					closeTask(t, task)
				}
			})
		})
	}
}

func TestPausedClassRunsNoStepOfTasksThatRegisterLater(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		ex.Pause(background.Autonomous)
		p := &probe{}
		task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if p.runs.Load() != 0 {
			t.Fatalf("the paused task ran %d steps", p.runs.Load())
		}
		closeTask(t, task)
	})
}

func TestFailedStepStopsTheTask(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
		broken := errors.New("broken")
		p := &probe{next: func(int64) (background.Next, error) { return background.Next{More: true}, broken }}
		var reported []error
		task := ex.Register("probe", background.Maintenance, p.step, func(err error) { reported = append(reported, err) })
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if len(reported) != 1 || !errors.Is(reported[0], broken) {
			t.Fatalf("the failure function got %v, want one %v", reported, broken)
		}
		closeTask(t, task)
	})
}

func TestWakeOfAClosedTaskDoesNothing(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		p := &probe{next: func(int64) (background.Next, error) { return background.Next{At: v.Now().Add(time.Second)}, nil }}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		ex.RunUntilQuiet()
		closeTask(t, task)
		closeTask(t, task)
		task.Wake()
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() after the close = %t, %s, want true and no deadline", quiet, next)
		}
	})
}

func TestCloseOfTheExecutorFailsWithRegistrations(t *testing.T) {
	ex := background.New(background.Options{Stepped: true})
	task := ex.Register("probe", background.Maintenance, (&probe{}).step, noFailure(t))
	stage := ex.Stage("loop", func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	}, nil)
	err := ex.Close()
	if err == nil || !strings.Contains(err.Error(), "task probe") || !strings.Contains(err.Error(), "stage loop") {
		t.Fatalf("Close() = %v, want an error that names the task probe and the stage loop", err)
	}
	closeTask(t, task)
	if err := stage.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := ex.Close(); err != nil {
		t.Fatalf("Close() after the task and the stage stopped = %v", err)
	}
	if err := ex.Close(); err != nil {
		t.Fatalf("second Close() = %v", err)
	}
}

func TestMisuseOfTheExecutorPanics(t *testing.T) {
	closedEx := background.New(background.Options{Stepped: true})
	if err := closedEx.Close(); err != nil {
		t.Fatal(err)
	}
	free := background.New(background.Options{})
	defer func() {
		if err := free.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	step := (&probe{}).step
	loop := func(context.Context) error { return nil }
	for name, f := range map[string]func(){
		"register on a closed executor": func() { closedEx.Register("probe", background.Maintenance, step, noFailure(t)) },
		"register with no class":        func() { free.Register("probe", background.Class(9), step, noFailure(t)) },
		"register with no step":         func() { free.Register("probe", background.Maintenance, nil, noFailure(t)) },
		"register with no failure":      func() { free.Register("probe", background.Maintenance, step, nil) },
		"stage on a closed executor":    func() { closedEx.Stage("loop", loop, nil) },
		"stage with no loop":            func() { free.Stage("loop", nil, nil) },
		"step in the free mode":         func() { free.Step() },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			f()
		})
	}
}

func TestStepPicksInTheOrderOfTheWakes(t *testing.T) {
	v := frozen()
	ex := background.New(background.Options{Clock: v, Stepped: true})
	start := v.Now()
	tasks := map[string]*background.Task{}
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		after := map[string]time.Duration{"d": 2 * time.Second, "e": time.Second}[name]
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 && after > 0 {
				return background.Next{At: start.Add(after)}, nil
			}
			return background.Next{}, nil
		}}
		// d and e are of different classes, so that the order of the
		// deadlines holds across the classes too.
		class := background.Maintenance
		if name == "d" {
			class = background.Autonomous
		}
		tasks[name] = ex.Register(name, class, p.step, noFailure(t))
	}
	tasks["d"].Wake()
	tasks["e"].Wake()
	ex.RunUntilQuiet()
	for _, name := range []string{"c", "a", "b"} {
		tasks[name].Wake()
	}
	if _, err := v.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	var order []string
	for {
		name, ok := ex.Step()
		if !ok {
			break
		}
		order = append(order, name)
	}
	if want := []string{"c", "a", "b", "e", "d"}; !slices.Equal(order, want) {
		t.Fatalf("Step ran %v, want %v: the woken tasks in the order of their wakes, then the due ones in the order of their deadlines", order, want)
	}
	for _, task := range tasks {
		closeTask(t, task)
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPickChoosesTheTask(t *testing.T) {
	var offered [][]string
	ex := background.New(background.Options{Stepped: true, Pick: func(ready []string) int {
		offered = append(offered, slices.Clone(ready))
		return len(ready) - 1
	}})
	var tasks []*background.Task
	for _, name := range []string{"a", "b", "c"} {
		task := ex.Register(name, background.Maintenance, (&probe{}).step, noFailure(t))
		task.Wake()
		tasks = append(tasks, task)
	}
	var order []string
	for {
		name, ok := ex.Step()
		if !ok {
			break
		}
		order = append(order, name)
	}
	if !slices.Equal(order, []string{"c", "b", "a"}) {
		t.Fatalf("Step ran %v, want c, b, a", order)
	}
	want := [][]string{{"a", "b", "c"}, {"a", "b"}, {"a"}}
	if !slices.EqualFunc(offered, want, slices.Equal) {
		t.Fatalf("Pick got %v, want %v", offered, want)
	}
	for _, task := range tasks {
		closeTask(t, task)
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPickOutOfRangePanics(t *testing.T) {
	ex := background.New(background.Options{Stepped: true, Pick: func(ready []string) int { return len(ready) }})
	task := ex.Register("probe", background.Maintenance, (&probe{}).step, noFailure(t))
	task.Wake()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Step did not panic on an index that Pick returned out of range")
			}
		}()
		ex.Step()
	}()
	closeTask(t, task)
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStepWithNoWorkReturnsFalse(t *testing.T) {
	ex := background.New(background.Options{Stepped: true})
	if name, ok := ex.Step(); ok {
		t.Fatalf("Step() = %q, true, with no task", name)
	}
	task := ex.Register("probe", background.Maintenance, (&probe{}).step, noFailure(t))
	if name, ok := ex.Step(); ok {
		t.Fatalf("Step() = %q, true, with no woken task", name)
	}
	closeTask(t, task)
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestFrozenVirtualAfterDoesNotSpin verifies that repeated Next.After waits
// in free mode while a frozen Virtual clock makes no monotonic progress are
// bounded by the executor's backoff, and still fire immediately once Advance
// reaches the deadline.
func TestFrozenVirtualAfterDoesNotSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		due := v.MonoNow().Add(time.Microsecond)
		var steps atomic.Int64
		var done atomic.Bool
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			steps.Add(1)
			if rem := due.Sub(v.MonoNow()); rem > 0 {
				return background.Next{After: rem}, nil
			}
			done.Store(true)
			return background.Next{}, nil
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
		ran := ex.RunUntilQuiet()
		wantSteps(t, ran, map[string]int{"probe": int(steps.Load())})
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

// TestFrozenVirtualAfterBackoffPreservesAdvancePrecision verifies that two
// Next.After waits at the same frozen instant 1ms before due preserve the
// exact Quiet deadline and run promptly after Advance in both modes.
func TestFrozenVirtualAfterBackoffPreservesAdvancePrecision(t *testing.T) {
	t.Run("free", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			due := v.MonoNow().Add(time.Millisecond)
			wantAt := v.Now().Add(time.Millisecond)
			var steps atomic.Int64
			var done atomic.Bool
			task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
				steps.Add(1)
				if rem := due.Sub(v.MonoNow()); rem > 0 {
					return background.Next{After: rem}, nil
				}
				done.Store(true)
				return background.Next{}, nil
			}, noFailure(t))
			task.Wake()
			synctest.Wait()
			// Second wait at the same frozen MonoNow activates the backoff.
			sleep(t, time.Millisecond)
			if got := steps.Load(); got != 2 {
				t.Fatalf("after second wait at frozen instant, steps = %d, want 2", got)
			}
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(wantAt) {
				t.Fatalf("Quiet() = (%t, %s), want (true, %s)", quiet, next, wantAt)
			}
			begun := clock.Monotonic()
			if _, err := v.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 3})
			if !done.Load() {
				t.Fatal("due work did not run after Advance(1ms)")
			}
			if got := clock.Monotonic().Sub(begun); got != 0 {
				t.Errorf("after Advance(1ms), task waited %s, want immediately", got)
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("free_backed_off_quiet_without_advance", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			due := v.MonoNow().Add(time.Nanosecond)
			var steps atomic.Int64
			task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
				steps.Add(1)
				if rem := due.Sub(v.MonoNow()); rem > 0 {
					return background.Next{After: rem}, nil
				}
				return background.Next{}, nil
			}, noFailure(t))
			task.Wake()
			synctest.Wait()
			// Second wait at the same frozen MonoNow activates the 10ms backoff.
			sleep(t, time.Nanosecond)
			if got := steps.Load(); got != 2 {
				t.Fatalf("after second wait at frozen instant, steps = %d, want 2", got)
			}
			// Move OS monotonic time past exactEnd while still inside the 10ms backoff.
			sleep(t, time.Millisecond)
			begun := clock.Monotonic()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
			if got := clock.Monotonic().Sub(begun); got != 0 {
				t.Fatalf("RunUntilQuiet waited %s while backed off with no Advance, want 0", got)
			}
			quiet, next := ex.Quiet()
			if !quiet {
				t.Fatal("Quiet() = false while backed off with no Advance, want true")
			}
			if want := v.Now().Add(time.Nanosecond); !next.Equal(want) {
				t.Fatalf("Quiet() next = %s, want %s", next, want)
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("free_partial_advance_restores_exact_remaining", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			due := v.MonoNow().Add(time.Millisecond)
			var steps atomic.Int64
			task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
				steps.Add(1)
				if rem := due.Sub(v.MonoNow()); rem > 0 {
					return background.Next{After: rem}, nil
				}
				return background.Next{}, nil
			}, noFailure(t))
			task.Wake()
			synctest.Wait()
			sleep(t, time.Millisecond)
			if got := steps.Load(); got != 2 {
				t.Fatalf("after second wait at frozen instant, steps = %d, want 2", got)
			}
			if _, err := v.Advance(500 * time.Microsecond); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if got := steps.Load(); got != 2 {
				t.Fatalf("after partial Advance(500us), steps = %d, want 2", got)
			}
			// Advancing 500us releases the 10ms backoff so the exact 500us left fires.
			sleep(t, 500*time.Microsecond)
			if got := steps.Load(); got != 3 {
				t.Fatalf("after remaining 500us elapsed, steps = %d, want 3", got)
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("stepped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v, Stepped: true})
			due := v.MonoNow().Add(time.Millisecond)
			wantAt := v.Now().Add(time.Millisecond)
			var steps atomic.Int64
			var done atomic.Bool
			task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
				steps.Add(1)
				if rem := due.Sub(v.MonoNow()); rem > 0 {
					return background.Next{After: rem}, nil
				}
				done.Store(true)
				return background.Next{}, nil
			}, noFailure(t))
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(wantAt) {
				t.Fatalf("Quiet() = (%t, %s), want (true, %s)", quiet, next, wantAt)
			}
			if _, err := v.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			if !done.Load() || steps.Load() != 3 {
				t.Fatalf("after Advance(1ms), done=%t steps=%d, want true and 3", done.Load(), steps.Load())
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})
}

// TestFrozenVirtualAfterBackoffAcrossMore verifies that Next.More steps
// between Next.After waits at the same frozen monotonic instant preserve the
// backoff state and do not spin, while still firing immediately on Advance.
func TestFrozenVirtualAfterBackoffAcrossMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		due := v.MonoNow().Add(time.Microsecond)
		var steps, passes atomic.Int64
		var done atomic.Bool
		first := true
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			steps.Add(1)
			if first {
				first = false
				return background.Next{More: true}, nil
			}
			first = true
			passes.Add(1)
			if rem := due.Sub(v.MonoNow()); rem > 0 {
				return background.Next{After: rem}, nil
			}
			done.Store(true)
			return background.Next{}, nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		sleep(t, 100*time.Millisecond)
		if done.Load() {
			t.Fatal("task ran past due while frozen 1us before deadline")
		}
		if got := passes.Load(); got == 0 || got > 20 || steps.Load() != 2*got {
			t.Fatalf("frozen 1us before due with More between waits ran %d passes (%d steps) in 100ms, want 1..20 passes of 2 steps", got, steps.Load())
		}
		begun := clock.Monotonic()
		if _, err := v.Advance(time.Microsecond); err != nil {
			t.Fatal(err)
		}
		ran := ex.RunUntilQuiet()
		wantSteps(t, ran, map[string]int{"probe": int(steps.Load())})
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

// TestPauseAdvanceResumeReleasesBackoff verifies that Advance releases the
// frozen Virtual backoff even while a task's class is paused, so Resume runs
// the due task immediately instead of waiting for an earlier timer of another
// class.
func TestPauseAdvanceResumeReleasesBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		due := v.MonoNow().Add(time.Millisecond)
		var steps atomic.Int64
		var done atomic.Bool
		task := ex.Register("m", background.Maintenance, func(context.Context) (background.Next, error) {
			steps.Add(1)
			if rem := due.Sub(v.MonoNow()); rem > 0 {
				return background.Next{After: rem}, nil
			}
			done.Store(true)
			return background.Next{}, nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		sleep(t, time.Millisecond)
		if got := steps.Load(); got != 2 {
			t.Fatalf("after second wait at frozen instant, steps = %d, want 2", got)
		}
		other := ex.Register("a", background.Autonomous, func(context.Context) (background.Next, error) {
			return background.Next{After: 8 * time.Millisecond}, nil
		}, noFailure(t))
		other.Wake()
		synctest.Wait()
		ex.Pause(background.Maintenance)
		if _, err := v.Advance(time.Millisecond); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if done.Load() {
			t.Fatal("paused task ran before Resume")
		}
		begun := clock.Monotonic()
		ex.Resume(background.Maintenance)
		synctest.Wait()
		if !done.Load() {
			t.Fatal("due task did not run immediately after Resume")
		}
		if got := clock.Monotonic().Sub(begun); got != 0 {
			t.Errorf("after Resume, due task waited %s, want immediately", got)
		}
		closeTask(t, task)
		closeTask(t, other)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestFrozenVirtualBackedOffTaskRunsByAdvancingToQuiet verifies that a loop
// of RunUntilQuiet and Advance to the deadline of Quiet reaches a backed-off
// task after OS time passed its duration on a frozen Virtual.
func TestFrozenVirtualBackedOffTaskRunsByAdvancingToQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		due := v.MonoNow().Add(time.Nanosecond)
		var steps atomic.Int64
		var done atomic.Bool
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			steps.Add(1)
			if rem := due.Sub(v.MonoNow()); rem > 0 {
				return background.Next{After: rem}, nil
			}
			done.Store(true)
			return background.Next{}, nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		// The second wait at the same frozen MonoNow activates the backoff.
		sleep(t, time.Nanosecond)
		if got := steps.Load(); got != 2 {
			t.Fatalf("after second wait at frozen instant, steps = %d, want 2", got)
		}
		// OS monotonic time passes the duration, inside the backoff.
		sleep(t, time.Millisecond)
		// The bound makes a deadline that does not move the clock fail the
		// test instead of spinning.
		for range 10 {
			ex.RunUntilQuiet()
			if done.Load() {
				break
			}
			_, next := ex.Quiet()
			if d := next.Sub(v.Now()); d > 0 {
				if _, err := v.Advance(d); err != nil {
					t.Fatal(err)
				}
			}
		}
		if !done.Load() {
			t.Fatalf("task did not run by advancing to the deadline of Quiet, steps = %d", steps.Load())
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestFrozenVirtualQuietDeadlineDoesNotDrift verifies that the deadline of a
// task waiting for a duration stays while OS time passes on a frozen Virtual.
func TestFrozenVirtualQuietDeadlineDoesNotDrift(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v})
		task := ex.Register("probe", background.Maintenance, func(context.Context) (background.Next, error) {
			return background.Next{After: 10 * time.Second}, nil
		}, noFailure(t))
		task.Wake()
		synctest.Wait()
		want := v.Now().Add(10 * time.Second)
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(want) {
			t.Fatalf("Quiet() = (%t, %s), want (true, %s)", quiet, next, want)
		}
		sleep(t, time.Second)
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(want) {
			t.Fatalf("Quiet() after 1s of OS time = (%t, %s), want (true, %s)", quiet, next, want)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
