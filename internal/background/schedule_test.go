package background_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

func TestScheduleArmsIdleTaskForFutureDeadline(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		at := v.Now().Add(10 * time.Second)
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Schedule(at)
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
			t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
		}
		if _, err := v.Advance(10*time.Second - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
			t.Fatalf("Quiet() before deadline = %t, %s, want true and %s", quiet, next, at)
		}
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() after deadline = %t, %s, want true and no deadline", quiet, next)
		}
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		closeTask(t, task)
	})
}

func TestScheduleRunsIdleTaskWhenAlreadyDue(t *testing.T) {
	cases := []struct {
		name  string
		delta time.Duration
	}{
		{name: "at_now", delta: 0},
		{name: "in_past", delta: -time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
				p := &probe{}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.Schedule(v.Now().Add(tc.delta))
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
				if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
					t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
				}
				closeTask(t, task)
			})
		})
	}
}

func TestScheduleWaitingDeadlineTransitions(t *testing.T) {
	t.Run("earlier_deadline_prepones", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			start := v.Now()
			early := start.Add(10 * time.Minute)
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(start.Add(time.Hour))
			task.Schedule(early)
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(early) {
				t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, early)
			}
			if _, err := v.Advance(10*time.Minute - time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if _, err := v.Advance(time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() after preponed deadline = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			closeTask(t, task)
		})
	})

	t.Run("equal_and_later_deadlines_ignored", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			at := v.Now().Add(10 * time.Minute)
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(at)
			task.Schedule(at)
			task.Schedule(at.Add(time.Hour))
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
				t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
			}
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() after deadline = %t, %s, want true and no deadline", quiet, next)
			}
			closeTask(t, task)
		})
	})

	for _, tc := range []struct {
		name  string
		delta time.Duration
	}{
		{name: "preponed_to_now", delta: 0},
		{name: "preponed_to_past", delta: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
				p := &probe{}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.Schedule(v.Now().Add(time.Hour))
				task.Schedule(v.Now().Add(tc.delta))
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
				if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
					t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
				}
				if _, err := v.Advance(2 * time.Hour); err != nil {
					t.Fatal(err)
				}
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
				closeTask(t, task)
			})
		})
	}
}

func TestScheduleRearmsAndDisarmsFreeModeTimer(t *testing.T) {
	t.Run("earlier_future_rearms_timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			start := v.Now()
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(start.Add(time.Hour))
			synctest.Wait()
			if p.runs.Load() != 0 {
				t.Fatalf("task ran %d times before deadline", p.runs.Load())
			}
			task.Schedule(start.Add(5 * time.Second))
			synctest.Wait()
			if _, err := v.Advance(5*time.Second - time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if p.runs.Load() != 0 {
				t.Fatalf("task ran %d times before preponed deadline", p.runs.Load())
			}
			if _, err := v.Advance(time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if p.runs.Load() != 1 {
				t.Fatalf("task ran %d times at preponed deadline, want 1", p.runs.Load())
			}
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if p.runs.Load() != 1 {
				t.Fatalf("task ran %d times after original deadline, want 1", p.runs.Load())
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("preponed_to_due_disarms_timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(v.Now().Add(time.Hour))
			synctest.Wait()
			task.Schedule(v.Now())
			synctest.Wait()
			if p.runs.Load() != 1 {
				t.Fatalf("task ran %d times after preponing to due, want 1", p.runs.Load())
			}
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
			}
			// Returning without ex.Close requires the timer goroutine to have exited.
		})
	})
}

func TestWakeAfterScheduleRunsNowAndClearsDeadline(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Schedule(v.Now().Add(time.Hour))
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() after Wake = %t, %s, want true and no deadline", quiet, next)
		}
		if _, err := v.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		closeTask(t, task)
	})
}

func TestScheduleWhilePausedWaitsForResume(t *testing.T) {
	t.Run("future_passed_during_pause", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			ex.Pause(background.Autonomous)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.Schedule(v.Now().Add(10 * time.Minute))
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() while paused = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("future_before_deadline_resumes_with_timer", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			ex.Pause(background.Autonomous)
			at := v.Now().Add(10 * time.Minute)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.Schedule(at)
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
				t.Fatalf("Quiet() after resume = %t, %s, want true and %s", quiet, next, at)
			}
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("already_due_waits_for_resume", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			ex.Pause(background.Autonomous)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.Schedule(v.Now())
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if p.runs.Load() != 0 {
				t.Fatalf("paused task ran %d times", p.runs.Load())
			}
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})
}

func TestScheduleNoOpsInOtherStates(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		task.Schedule(v.Now())
		task.Schedule(v.Now().Add(time.Hour))
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
		}
		if _, err := v.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("running", func(t *testing.T) {
		for _, m := range modes {
			t.Run(m.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := frozen()
					ex := background.New(background.Options{Clock: v, Stepped: m.stepped})
					b := newBlocker()
					var runs atomic.Int64
					task := ex.Register("blocker", background.Maintenance, func(ctx context.Context) (background.Next, error) {
						runs.Add(1)
						return b.step(ctx)
					}, noFailure(t))
					task.Wake()
					done := make(chan struct{})
					go func() {
						ex.RunUntilQuiet()
						close(done)
					}()
					<-b.began
					task.Schedule(v.Now())
					task.Schedule(v.Now().Add(time.Second))
					close(b.release)
					synctest.Wait()
					if !closed(done) {
						t.Fatal("RunUntilQuiet did not return after step ended")
					}
					if runs.Load() != 1 {
						t.Fatalf("Schedule during running caused %d runs, want 1", runs.Load())
					}
					if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
						t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
					}
					if _, err := v.Advance(time.Hour); err != nil {
						t.Fatal(err)
					}
					wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
					closeTask(t, task)
					if err := ex.Close(); err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	})

	t.Run("elapsing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			p := &probe{next: func(run int64) (background.Next, error) {
				if run == 1 {
					return background.Next{After: time.Hour}, nil
				}
				return background.Next{}, nil
			}}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Wake()
			synctest.Wait()
			task.Schedule(v.Now())
			task.Schedule(v.Now().Add(time.Second))
			synctest.Wait()
			if p.runs.Load() != 1 {
				t.Fatalf("Schedule during elapsing caused %d runs, want 1", p.runs.Load())
			}
			sleep(t, time.Hour)
			if p.runs.Load() != 2 {
				t.Fatalf("after elapsed duration, runs = %d, want 2", p.runs.Load())
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("failed", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			broken := errors.New("broken")
			p := &probe{next: func(int64) (background.Next, error) { return background.Next{}, broken }}
			var reported int
			task := ex.Register("probe", background.Maintenance, p.step, func(error) { reported++ })
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			task.Schedule(v.Now())
			task.Schedule(v.Now().Add(time.Second))
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if reported != 1 {
				t.Fatalf("reported = %d, want 1", reported)
			}
			closeTask(t, task)
		})
	})

	t.Run("closed", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(v.Now().Add(time.Hour))
			closeTask(t, task)
			task.Schedule(v.Now())
			task.Schedule(v.Now().Add(time.Second))
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() after Close = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(2 * time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		})
	})
}

func TestScheduleDueCoalescesWithSubsequentWake(t *testing.T) {
	v := frozen()
	ex := background.New(background.Options{Clock: v, Stepped: true})
	p := &probe{}
	task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
	task.Schedule(v.Now())
	task.Wake()
	wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
	closeTask(t, task)
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestScheduleDueRunsBeforeAWakeThatComesAfterIt(t *testing.T) {
	cases := []struct {
		name  string
		armed bool
	}{
		{name: "idle", armed: false},
		{name: "waiting", armed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v, Stepped: true})
			a := ex.Register("a", background.Maintenance, (&probe{}).step, noFailure(t))
			b := ex.Register("b", background.Maintenance, (&probe{}).step, noFailure(t))
			if tc.armed {
				a.Schedule(v.Now().Add(time.Hour))
			}
			a.Schedule(v.Now())
			b.Wake()
			var order []string
			for name, ok := ex.Step(); ok; name, ok = ex.Step() {
				order = append(order, name)
			}
			if want := []string{"a", "b"}; !slices.Equal(order, want) {
				t.Fatalf("steps ran in the order %q, want %q", order, want)
			}
			closeTask(t, a)
			closeTask(t, b)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScheduleAfterArmsIdleTaskForDuration(t *testing.T) {
	inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
		const d = 10 * time.Second
		start := v.Now()
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.ScheduleAfter(d)
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(start.Add(d)) {
			t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, start.Add(d))
		}
		if _, err := v.Advance(d - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() after firing = %t, %s, want true and no deadline", quiet, next)
		}
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		closeTask(t, task)
	})

	t.Run("free_mode_elapsed_while_frozen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.ScheduleAfter(5 * time.Second)
			synctest.Wait()
			if p.runs.Load() != 0 {
				t.Fatalf("task ran %d times before duration elapsed", p.runs.Load())
			}
			sleep(t, 5*time.Second-time.Nanosecond)
			if p.runs.Load() != 0 {
				t.Fatalf("task ran %d times 1ns before duration elapsed", p.runs.Load())
			}
			sleep(t, time.Nanosecond)
			if p.runs.Load() != 1 {
				t.Fatalf("task ran %d times after duration elapsed, want 1", p.runs.Load())
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestScheduleAfterRunsIdleTaskWhenNonPositive(t *testing.T) {
	for _, tc := range []struct {
		name string
		d    time.Duration
	}{
		{name: "zero", d: 0},
		{name: "negative", d: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
				p := &probe{}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.ScheduleAfter(tc.d)
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
				if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
					t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
				}
				closeTask(t, task)
			})
		})
	}
}

func TestScheduleAfterWhilePausedWaitsForResume(t *testing.T) {
	t.Run("duration_elapsed_during_pause", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			ex.Pause(background.Autonomous)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.ScheduleAfter(10 * time.Minute)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() while paused = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("non_positive_waits_for_resume", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, _ *clock.Virtual) {
			ex.Pause(background.Autonomous)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.ScheduleAfter(0)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if p.runs.Load() != 0 {
				t.Fatalf("paused task ran %d times", p.runs.Load())
			}
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("remaining_wait_after_resume", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			ex.Pause(background.Autonomous)
			at := v.Now().Add(10 * time.Minute)
			p := &probe{}
			task := ex.Register("probe", background.Autonomous, p.step, noFailure(t))
			task.ScheduleAfter(10 * time.Minute)
			ex.Resume(background.Autonomous)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
				t.Fatalf("Quiet() after resume = %t, %s, want true and %s", quiet, next, at)
			}
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})
}

func TestScheduleAfterNoOpsInOtherStates(t *testing.T) {
	t.Run("waiting", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			at := v.Now().Add(time.Hour)
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Schedule(at)
			task.ScheduleAfter(0)
			task.ScheduleAfter(time.Second)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(at) {
				t.Fatalf("Quiet() = %t, %s, want true and %s", quiet, next, at)
			}
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("mono_waiting", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			due := v.MonoNow().Add(time.Hour)
			p := &probe{next: func(run int64) (background.Next, error) {
				if run == 1 {
					return background.Next{AtMono: due}, nil
				}
				return background.Next{}, nil
			}}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			task.ScheduleAfter(0)
			task.ScheduleAfter(time.Second)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			closeTask(t, task)
		})
	})

	t.Run("elapsing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := frozen()
			ex := background.New(background.Options{Clock: v})
			p := &probe{next: func(run int64) (background.Next, error) {
				if run == 1 {
					return background.Next{After: time.Hour}, nil
				}
				return background.Next{}, nil
			}}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.Wake()
			synctest.Wait()
			task.ScheduleAfter(0)
			task.ScheduleAfter(time.Second)
			synctest.Wait()
			if p.runs.Load() != 1 {
				t.Fatalf("ScheduleAfter during elapsing caused %d runs, want 1", p.runs.Load())
			}
			sleep(t, time.Hour)
			if p.runs.Load() != 2 {
				t.Fatalf("after elapsed duration, runs = %d, want 2", p.runs.Load())
			}
			closeTask(t, task)
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("ready", func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		task.ScheduleAfter(0)
		task.ScheduleAfter(time.Second)
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
			t.Fatalf("Quiet() = %t, %s, want true and no deadline", quiet, next)
		}
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("running", func(t *testing.T) {
		for _, m := range modes {
			t.Run(m.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := frozen()
					ex := background.New(background.Options{Clock: v, Stepped: m.stepped})
					b := newBlocker()
					var runs atomic.Int64
					task := ex.Register("blocker", background.Maintenance, func(ctx context.Context) (background.Next, error) {
						runs.Add(1)
						return b.step(ctx)
					}, noFailure(t))
					task.Wake()
					done := make(chan struct{})
					go func() {
						ex.RunUntilQuiet()
						close(done)
					}()
					<-b.began
					task.ScheduleAfter(0)
					task.ScheduleAfter(time.Second)
					close(b.release)
					synctest.Wait()
					if !closed(done) {
						t.Fatal("RunUntilQuiet did not return after step ended")
					}
					if runs.Load() != 1 {
						t.Fatalf("ScheduleAfter during running caused %d runs, want 1", runs.Load())
					}
					if _, err := v.Advance(time.Hour); err != nil {
						t.Fatal(err)
					}
					wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
					closeTask(t, task)
					if err := ex.Close(); err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	})

	t.Run("failed", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			broken := errors.New("broken")
			p := &probe{next: func(int64) (background.Next, error) { return background.Next{}, broken }}
			var reported int
			task := ex.Register("probe", background.Maintenance, p.step, func(error) { reported++ })
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			task.ScheduleAfter(0)
			task.ScheduleAfter(time.Second)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if reported != 1 {
				t.Fatalf("reported = %d, want 1", reported)
			}
			closeTask(t, task)
		})
	})

	t.Run("closed", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.ScheduleAfter(time.Hour)
			closeTask(t, task)
			task.ScheduleAfter(0)
			task.ScheduleAfter(time.Second)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() after Close = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(2 * time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
		})
	})
}

func TestScheduleAfterCoalescesWithWake(t *testing.T) {
	t.Run("wake_before_end_clears_deadline", func(t *testing.T) {
		inBoth(t, func(t *testing.T, ex *background.Executor, v *clock.Virtual) {
			p := &probe{}
			task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
			task.ScheduleAfter(time.Hour)
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			task.Wake()
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
			if quiet, next := ex.Quiet(); !quiet || !next.IsZero() {
				t.Fatalf("Quiet() after Wake = %t, %s, want true and no deadline", quiet, next)
			}
			if _, err := v.Advance(2 * time.Hour); err != nil {
				t.Fatal(err)
			}
			wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
			closeTask(t, task)
		})
	})

	t.Run("due_schedule_after_coalesces_with_wake", func(t *testing.T) {
		v := frozen()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		p := &probe{}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.ScheduleAfter(0)
		task.Wake()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
