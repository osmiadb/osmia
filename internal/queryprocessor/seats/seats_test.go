package seats

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for range 10000 {
		synctest.Wait()
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

func TestYieldWakesInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		ctx := t.Context()

		var holder Turn
		holder.Enable(p, NewStatement())
		if err := holder.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("holder acquire: %v", err)
		}

		const n = 3
		names := []string{"A", "B", "C"}
		var order []string
		done := make([]chan error, n)
		for i := range n {
			done[i] = make(chan error, 1)
			var w Turn
			w.Enable(p, NewStatement())
			go func(idx int) {
				err := w.Step(ctx, HeavyAfter, nil)
				if err == nil {
					order = append(order, names[idx])
					w.Release()
				}
				done[idx] <- err
			}(i)
			waitFor(t, func() bool { return p.Snapshot().Waiting == i+1 }, "waiter did not enqueue")
		}

		holder.Yield()
		for i := range n {
			if err := <-done[i]; err != nil {
				t.Fatalf("waiter %s: %v", names[i], err)
			}
		}
		if !slices.Equal(order, names) {
			t.Fatalf("wake order = %v, want %v", order, names)
		}
		if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 || sn.Seats != 1 {
			t.Fatalf("final snapshot = %+v, want {Seats:1 Running:0 Waiting:0}", sn)
		}
	})
}

func TestSliceRotatesOnlyWithWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		ctx := t.Context()

		var a Turn
		a.Enable(p, NewStatement())
		if err := a.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("a acquire: %v", err)
		}
		// Alone: running many slices must not release, queue, or wait.
		for range 10 {
			if err := a.Step(ctx, Slice, nil); err != nil {
				t.Fatalf("alone slice: %v", err)
			}
		}
		if a.WaitDuration() != 0 || !a.Held() {
			t.Fatalf("alone holder WaitDuration=%v Held=%t, want 0, true", a.WaitDuration(), a.Held())
		}
		if sn := p.Snapshot(); sn.Running != 1 || sn.Waiting != 0 {
			t.Fatalf("alone snapshot = %+v, want Running=1 Waiting=0", sn)
		}

		var b Turn
		b.Enable(p, NewStatement())
		bRan := make(chan struct{})
		bDone := make(chan error, 1)
		go func() {
			err := b.Step(ctx, HeavyAfter, nil)
			if err == nil {
				close(bRan)
				// Advance virtual time while B holds the seat so A measures wait > 0.
				if _, aerr := clk.Advance(25 * time.Millisecond); aerr != nil {
					b.Release()
					bDone <- aerr
					return
				}
				b.Release()
			}
			bDone <- err
		}()
		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 }, "B did not enqueue")

		// One unit below Slice must not rotate.
		if err := a.Step(ctx, Slice-1, nil); err != nil {
			t.Fatalf("below slice: %v", err)
		}
		if sn := p.Snapshot(); sn.Waiting != 1 {
			t.Fatalf("rotated before Slice units: %+v", sn)
		}

		// Reaching Slice with a waiter rotates to B and waits until B releases.
		if err := a.Step(ctx, 1, nil); err != nil {
			t.Fatalf("rotate at Slice: %v", err)
		}
		<-bRan
		if err := <-bDone; err != nil {
			t.Fatalf("B err: %v", err)
		}
		if a.WaitDuration() != 25*time.Millisecond {
			t.Fatalf("A WaitDuration = %v, want 25ms", a.WaitDuration())
		}
		a.Release()
		if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("final snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})
}

func TestCancelWakesTheWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		stmt := NewStatement()

		var holder Turn
		holder.Enable(p, NewStatement())
		if err := holder.Step(t.Context(), HeavyAfter, nil); err != nil {
			t.Fatalf("holder acquire: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		var w Turn
		w.Enable(p, stmt)
		done := make(chan error, 1)
		go func() {
			done <- w.Step(ctx, HeavyAfter, nil)
		}()
		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 && stmt.IsWaiting() }, "waiter did not reach WAITING")

		if _, err := clk.Advance(10 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		cancel()
		err := <-done
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter err = %v, want context.Canceled", err)
		}
		if stmt.IsWaiting() {
			t.Fatal("stmt still reports WAITING after cancel")
		}
		if sn := p.Snapshot(); sn.Running != 1 || sn.Waiting != 0 {
			t.Fatalf("after cancel snapshot = %+v, want Running=1 Waiting=0", sn)
		}
		if w.WaitDuration() != 10*time.Millisecond {
			t.Fatalf("canceled waiter WaitDuration = %v, want 10ms", w.WaitDuration())
		}
		holder.Release()
		if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("after holder release snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})
}

func TestCancelTogetherWithTheGrant(t *testing.T) {
	t.Run("deterministic cancelWait hands granted seat to next FIFO waiter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			p := NewPool(clk, 1)
			s1 := NewStatement()
			s2 := NewStatement()

			// Occupy the single seat via holder, queue w1 then w2.
			p.mu.Lock()
			p.free = 0
			w1 := &waiter{ch: make(chan struct{}, 1), stmt: s1}
			w2 := &waiter{ch: make(chan struct{}, 1), stmt: s2}
			p.enqueueLocked(w1)
			s1.enterWait()
			p.enqueueLocked(w2)
			s2.enterWait()
			// Simulate holder granting the seat to w1 concurrently with w1's ctx.Done().
			popped := p.popFrontLocked()
			if popped != w1 {
				p.mu.Unlock()
				t.Fatalf("popped waiter != w1")
			}
			w1.granted = true
			s1.waitToCompute()
			w1.ch <- struct{}{}
			p.mu.Unlock()

			start := clk.MonoNow()
			if _, err := clk.Advance(7 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			waited := p.cancelWait(w1, start)
			if waited != 7*time.Millisecond {
				t.Fatalf("waited = %v, want 7ms", waited)
			}
			if s1.IsWaiting() {
				t.Fatal("s1 still WAITING")
			}
			// w2 must have received the handed-on seat immediately.
			p.mu.Lock()
			w2Granted := w2.granted
			p.mu.Unlock()
			if !w2Granted {
				t.Fatal("granted seat was leaked instead of handed to w2")
			}
			select {
			case <-w2.ch:
			default:
				t.Fatal("w2 grant channel was not signaled")
			}
			if sn := p.Snapshot(); sn.Running != 1 || sn.Waiting != 0 {
				t.Fatalf("after hand-on snapshot = %+v, want Running=1 Waiting=0", sn)
			}
			p.release(s2)
			if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("after w2 release snapshot = %+v, want Running=0 Waiting=0", sn)
			}
		})
	})

	t.Run("waitForGrant with preloaded grant and canceled ctx never leaks seat", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			p := NewPool(clk, 1)
			s1 := NewStatement()
			s2 := NewStatement()

			p.mu.Lock()
			p.free = 0
			w1 := &waiter{ch: make(chan struct{}, 1), stmt: s1, granted: true}
			w1.ch <- struct{}{}
			s1.enterCompute()
			w2 := &waiter{ch: make(chan struct{}, 1), stmt: s2}
			p.enqueueLocked(w2)
			s2.enterWait()
			p.mu.Unlock()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := p.waitForGrant(ctx, w1, clk.MonoNow(), ctx.Err)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("waitForGrant err = %v, want context.Canceled", err)
			}
			<-w2.ch
			if sn := p.Snapshot(); sn.Running != 1 || sn.Waiting != 0 {
				t.Fatalf("after waitForGrant snapshot = %+v, want Running=1 Waiting=0", sn)
			}
			p.release(s2)
			if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("after w2 release snapshot = %+v, want Running=0 Waiting=0", sn)
			}
		})
	})
}

func TestImmediatePostYieldReseat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		ctx := t.Context()

		stmtA := NewStatement()
		var a Turn
		a.Enable(p, stmtA)
		if err := a.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("A initial acquire: %v", err)
		}
		// A yields to send 1 row/chunk.
		a.Yield()
		if a.Held() {
			t.Fatal("A still holds seat after Yield")
		}
		if !a.NeedsCheck() {
			t.Fatal("heavy Turn did not mark NeedsCheck after Yield")
		}

		// B acquires the single seat while A is yielded.
		var b Turn
		b.Enable(p, NewStatement())
		if err := b.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("B acquire: %v", err)
		}

		rowsRead := 1
		aResumed := make(chan struct{})
		aDone := make(chan error, 1)
		go func() {
			// Very next Step (only 1 unit) must block BEFORE reading row 2.
			if err := a.Step(ctx, 1, nil); err != nil {
				aDone <- err
				return
			}
			rowsRead++
			close(aResumed)
			a.Release()
			aDone <- nil
		}()

		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 && stmtA.IsWaiting() }, "A did not re-queue on first Step after Yield")
		if rowsRead != 1 {
			t.Fatalf("A read row %d before re-acquiring the seat", rowsRead)
		}
		b.Release()
		<-aResumed
		if err := <-aDone; err != nil {
			t.Fatalf("A err: %v", err)
		}
		if rowsRead != 2 {
			t.Fatalf("rowsRead = %d, want 2", rowsRead)
		}
	})
}

func TestLightTakesNoSeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		ctx := t.Context()

		var holder Turn
		holder.Enable(p, NewStatement())
		if err := holder.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("holder acquire: %v", err)
		}

		var light Turn
		light.Enable(p, NewStatement())
		for range HeavyAfter - 1 {
			if err := light.Step(ctx, 1, nil); err != nil {
				t.Fatalf("light step: %v", err)
			}
		}
		if light.Heavy() || light.Held() || light.WaitDuration() != 0 {
			t.Fatalf("light turn became heavy=%t held=%t wait=%v", light.Heavy(), light.Held(), light.WaitDuration())
		}
		if sn := p.Snapshot(); sn.Running != 1 || sn.Waiting != 0 {
			t.Fatalf("light snapshot = %+v, want Running=1 Waiting=0", sn)
		}

		// The HeavyAfter-th unit must block on the held seat.
		done := make(chan error, 1)
		go func() {
			done <- light.Step(ctx, 1, nil)
		}()
		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 }, "goroutine did not queue at HeavyAfter")
		holder.Release()
		if err := <-done; err != nil {
			t.Fatalf("acquire at HeavyAfter: %v", err)
		}
		light.Release()
	})
}

func TestRetryCountBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		ctx := t.Context()

		var holder Turn
		holder.Enable(p, NewStatement())
		if err := holder.Step(ctx, HeavyAfter, nil); err != nil {
			t.Fatalf("holder acquire: %v", err)
		}

		checks := 0
		var w Turn
		w.Enable(p, NewStatement())
		done := make(chan error, 1)
		go func() {
			// Single wait must invoke check exactly twice: once before queuing
			// and once immediately after waking with a grant (tries <= 1).
			done <- w.Step(ctx, HeavyAfter, func() error {
				checks++
				return nil
			})
		}()
		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 }, "waiter did not enqueue")
		holder.Release()
		if err := <-done; err != nil {
			t.Fatalf("waiter err: %v", err)
		}
		if checks != 2 {
			t.Fatalf("check calls = %d, want 2 (before queue and after grant)", checks)
		}
		w.Release()
	})
}

func TestStatementWaitingState(t *testing.T) {
	s := NewStatement()
	if s.IsWaiting() {
		t.Fatal("empty statement reported WAITING")
	}
	s.enterWait()
	if !s.IsWaiting() {
		t.Fatal("waiting=1 computing=0 did not report WAITING")
	}
	s.enterCompute()
	if s.IsWaiting() {
		t.Fatal("waiting=1 computing=1 reported WAITING")
	}
	s.leaveCompute()
	if !s.IsWaiting() {
		t.Fatal("waiting=1 computing=0 after leaveCompute did not report WAITING")
	}
	s.waitToCompute()
	if s.IsWaiting() {
		t.Fatal("waiting=0 computing=1 reported WAITING")
	}
	s.leaveCompute()
	if s.IsWaiting() {
		t.Fatal("waiting=0 computing=0 reported WAITING")
	}
}

func TestWaitObserverAndResetPreservesWaitDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		p := NewPool(clk, 1)
		var observed []time.Duration
		p.SetWaitObserver(func(d time.Duration) {
			observed = append(observed, d)
		})

		var holder Turn
		holder.Enable(p, NewStatement())
		if err := holder.Step(t.Context(), HeavyAfter, nil); err != nil {
			t.Fatal(err)
		}

		var w Turn
		w.Enable(p, NewStatement())
		done := make(chan error, 1)
		go func() {
			done <- w.Step(t.Context(), HeavyAfter, nil)
		}()
		waitFor(t, func() bool { return p.Snapshot().Waiting == 1 }, "waiter did not enqueue")
		if _, err := clk.Advance(15 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		holder.Release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		w.FinishStatement()
		if !slices.Equal(observed, []time.Duration{15 * time.Millisecond}) {
			t.Fatalf("observed = %v, want [15ms]", observed)
		}
		w.Reset()
		if w.Units() != 0 || w.Heavy() || w.NeedsCheck() || w.WaitDuration() != 15*time.Millisecond {
			t.Fatalf("after Reset: units=%d heavy=%t need=%t wait=%v", w.Units(), w.Heavy(), w.NeedsCheck(), w.WaitDuration())
		}
		// Re-attach for the uncontended second statement; it must not emit a bogus observation.
		w.Enable(p, NewStatement())
		if err := w.Step(t.Context(), HeavyAfter, nil); err != nil {
			t.Fatal(err)
		}
		if !w.Held() {
			t.Fatal("uncontended second statement did not acquire a seat after Enable")
		}
		w.FinishStatement()
		if len(observed) != 1 {
			t.Fatalf("uncontended second statement observed = %v, want len 1", observed)
		}
	})
}

func TestConcurrentHeavyStress(t *testing.T) {
	clk := clock.Real{}
	p := NewPool(clk, 2)
	const workers = 6
	if err := testworkers.EachOn(workers, workers, func(i int) error {
		var tr Turn
		tr.Enable(p, NewStatement())
		defer tr.FinishStatement()
		for range 12 {
			if err := tr.Step(t.Context(), Slice, nil); err != nil {
				return err
			}
			if i%2 == 0 {
				tr.Yield()
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("concurrent stress: %v", err)
	}
	if sn := p.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

func TestForkJoinWaitsObservedSeparately(t *testing.T) {
	t.Run("parallel child FinishStatement emits separate waits and keeps caller WaitDuration", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			p := NewPool(clk, 1)
			var mu sync.Mutex
			var observed []time.Duration
			p.SetWaitObserver(func(d time.Duration) {
				mu.Lock()
				observed = append(observed, d)
				mu.Unlock()
			})

			var holder Turn
			holder.Enable(p, NewStatement())
			if err := holder.Step(t.Context(), HeavyAfter, nil); err != nil {
				t.Fatal(err)
			}

			var parent Turn
			parent.Enable(p, NewStatement())
			parent.AddUnits(HeavyAfter)
			parent.Yield()

			c0 := parent.Part()
			c1 := parent.Part()
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i, child := range []*Turn{&c0, &c1} {
				wg.Go(func() {
					defer child.FinishStatement()
					errs[i] = child.Step(t.Context(), 1, nil)
				})
			}

			waitFor(t, func() bool { return p.Snapshot().Waiting == 2 }, "both children did not enqueue")
			if _, err := clk.Advance(100 * time.Millisecond); err != nil {
				holder.Release()
				t.Fatal(err)
			}
			holder.Release()
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("child %d err: %v", i, err)
				}
			}

			parent.MergeFrom(&c0)
			parent.MergeFrom(&c1)
			if got := parent.WaitDuration(); got != 0 {
				t.Fatalf("parent WaitDuration = %v, want 0 (must not sum overlapping child waits)", got)
			}
			parent.FinishStatement()
			mu.Lock()
			got := slices.Clone(observed)
			mu.Unlock()
			want := []time.Duration{100 * time.Millisecond, 100 * time.Millisecond}
			if !slices.Equal(got, want) {
				t.Fatalf("observed = %v, want %v", got, want)
			}
		})
	})

	t.Run("child waits stay out of the wait of a caller that waited", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			p := NewPool(clk, 1)
			var mu sync.Mutex
			var observed []time.Duration
			p.SetWaitObserver(func(d time.Duration) {
				mu.Lock()
				observed = append(observed, d)
				mu.Unlock()
			})

			var holder Turn
			holder.Enable(p, NewStatement())
			if err := holder.Step(t.Context(), HeavyAfter, nil); err != nil {
				t.Fatal(err)
			}

			var parent Turn
			parent.Enable(p, NewStatement())
			pDone := make(chan error, 1)
			go func() {
				pDone <- parent.Step(t.Context(), HeavyAfter, nil)
			}()
			waitFor(t, func() bool { return p.Snapshot().Waiting == 1 }, "parent did not enqueue")
			if _, err := clk.Advance(30 * time.Millisecond); err != nil {
				holder.Release()
				t.Fatal(err)
			}
			holder.Release()
			if err := <-pDone; err != nil {
				t.Fatal(err)
			}
			parent.Yield()

			if err := holder.Step(t.Context(), HeavyAfter, nil); err != nil {
				t.Fatal(err)
			}
			c0 := parent.Part()
			c1 := parent.Part()
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i, child := range []*Turn{&c0, &c1} {
				wg.Go(func() {
					defer child.FinishStatement()
					errs[i] = child.Step(t.Context(), 1, nil)
				})
			}
			waitFor(t, func() bool { return p.Snapshot().Waiting == 2 }, "both children did not enqueue")
			if _, err := clk.Advance(100 * time.Millisecond); err != nil {
				holder.Release()
				t.Fatal(err)
			}
			holder.Release()
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("child %d err: %v", i, err)
				}
			}

			parent.MergeFrom(&c0)
			parent.MergeFrom(&c1)
			if got := parent.WaitDuration(); got != 30*time.Millisecond {
				t.Fatalf("parent WaitDuration = %v, want 30ms", got)
			}
			parent.FinishStatement()
			mu.Lock()
			got := slices.Clone(observed)
			mu.Unlock()
			want := []time.Duration{100 * time.Millisecond, 100 * time.Millisecond, 30 * time.Millisecond}
			if !slices.Equal(got, want) {
				t.Fatalf("observed = %v, want %v", got, want)
			}
		})
	})
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestAcquireAndRotateIgnoreBackwardWallJump(t *testing.T) {
	t.Run("acquire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			v.Freeze()
			clk := &wallJumpClock{Virtual: v}
			clk.wallOffset.Store(-int64(time.Hour))
			p := NewPool(clk, 1)

			holder := NewStatement()
			if waited, dur, err := p.acquire(t.Context(), holder, nil); err != nil || waited || dur != 0 {
				t.Fatalf("holder acquire = (%t, %v, %v), want (false, 0, nil)", waited, dur, err)
			}

			stmt := NewStatement()
			type result struct {
				waited bool
				dur    time.Duration
				err    error
			}
			done := make(chan result, 1)
			go func() {
				waited, dur, err := p.acquire(t.Context(), stmt, nil)
				done <- result{waited: waited, dur: dur, err: err}
			}()
			waitFor(t, func() bool { return p.Snapshot().Waiting == 1 && stmt.IsWaiting() }, "acquire did not enqueue")

			clk.wallOffset.Store(-2 * int64(time.Hour))
			if _, err := v.Advance(25 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			p.release(holder)
			res := <-done
			if res.err != nil || !res.waited || res.dur != 25*time.Millisecond {
				t.Fatalf("acquire after -1h wall jump = %+v, want {waited:true dur:25ms err:nil}", res)
			}
			p.release(stmt)
		})
	})

	t.Run("rotate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			v.Freeze()
			clk := &wallJumpClock{Virtual: v}
			clk.wallOffset.Store(-int64(time.Hour))
			p := NewPool(clk, 1)

			stmtA := NewStatement()
			if waited, _, err := p.acquire(t.Context(), stmtA, nil); err != nil || waited {
				t.Fatalf("A acquire = (%t, %v), want (false, nil)", waited, err)
			}
			stmtB := NewStatement()
			bGot := make(chan struct{})
			bDone := make(chan error, 1)
			go func() {
				_, _, err := p.acquire(t.Context(), stmtB, nil)
				if err == nil {
					close(bGot)
				}
				bDone <- err
			}()
			waitFor(t, func() bool { return p.Snapshot().Waiting == 1 && stmtB.IsWaiting() }, "B did not enqueue")

			type result struct {
				rotated bool
				waited  bool
				dur     time.Duration
				err     error
			}
			aDone := make(chan result, 1)
			go func() {
				rotated, waited, dur, err := p.rotate(t.Context(), stmtA, nil)
				aDone <- result{rotated: rotated, waited: waited, dur: dur, err: err}
			}()
			<-bGot
			waitFor(t, func() bool { return p.Snapshot().Waiting == 1 && stmtA.IsWaiting() }, "rotate did not re-enqueue A")

			clk.wallOffset.Store(-2 * int64(time.Hour))
			if _, err := v.Advance(30 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			p.release(stmtB)
			if err := <-bDone; err != nil {
				t.Fatalf("B acquire err: %v", err)
			}
			res := <-aDone
			if res.err != nil || !res.rotated || !res.waited || res.dur != 30*time.Millisecond {
				t.Fatalf("rotate after -1h wall jump = %+v, want {rotated:true waited:true dur:30ms err:nil}", res)
			}
			p.release(stmtA)
		})
	})
}
