package journaltest

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
)

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (c *Cluster) steppedChan() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stepped
}

// TestWaitUntilSettlesBeforeCond checks that WaitUntil waits until every other
// goroutine in the synctest bubble is durably blocked before each call to cond,
// both on initial entry and after a step, without advancing the Scheduler when
// cond is already true.
func TestWaitUntilSettlesBeforeCond(t *testing.T) {
	t.Run("on entry", func(t *testing.T) {
		prev := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prev)
		synctest.Test(t, func(t *testing.T) {
			c := NewCluster(ClusterConfig{Seed: 1, Nodes: 1})
			defer c.Close()
			before := c.steppedChan()
			done := make(chan struct{})
			// With GOMAXPROCS=1, the spawned goroutine sits in runnext until
			// WaitUntil blocks; WaitUntil must settle before calling cond.
			go func() { close(done) }()
			calls := 0
			if err := c.WaitUntil(t.Context(), func() bool {
				calls++
				return isClosed(done)
			}); err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("cond ran %d times, want 1", calls)
			}
			if c.steppedChan() != before {
				t.Fatal("WaitUntil ran a scheduler event even though cond became true after settling")
			}
		})
	})

	t.Run("after a step", func(t *testing.T) {
		prev := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prev)
		synctest.Test(t, func(t *testing.T) {
			c := NewCluster(ClusterConfig{Seed: 1, Nodes: 1})
			defer c.Close()
			wake := make(chan struct{})
			done := make(chan struct{})
			go func() {
				<-wake
				close(done)
			}()
			c.s.After(0, "journaltest/wake", func() {
				c.event(func() { close(wake) })
			})
			// c.event closes wake before c.stepped, so with GOMAXPROCS=1 the
			// waiter wakes in runnext ahead of the worker goroutine; WaitUntil
			// must wait for the worker to close done before calling cond.
			sawUnsettled := false
			if err := c.WaitUntil(t.Context(), func() bool {
				if isClosed(wake) {
					if !isClosed(done) {
						sawUnsettled = true
					}
					return true
				}
				return false
			}); err != nil {
				t.Fatal(err)
			}
			<-done
			if sawUnsettled {
				t.Fatal("WaitUntil called cond after wake closed and before the woken goroutine finished")
			}
		})
	})

	t.Run("back to back does not step", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := NewCluster(ClusterConfig{Seed: 1, Nodes: 1})
			defer c.Close()
			before := c.steppedChan()
			if err := c.WaitUntil(t.Context(), func() bool { return true }); err != nil {
				t.Fatal(err)
			}
			if err := c.WaitUntil(t.Context(), func() bool { return true }); err != nil {
				t.Fatal(err)
			}
			if c.steppedChan() != before {
				t.Fatal("back-to-back WaitUntil ran a scheduler event when cond was already true")
			}
		})
	})

	t.Run("concurrent waiters share settle", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := NewCluster(ClusterConfig{Seed: 1, Nodes: 1})
			defer c.Close()
			wake := make(chan struct{})
			done := make(chan struct{})
			go func() {
				<-wake
				close(done)
			}()
			c.s.After(0, "journaltest/wake", func() {
				c.event(func() { close(wake) })
			})
			errs := make(chan error, 2)
			for range 2 {
				go func() {
					var unsettled bool
					err := c.WaitUntil(t.Context(), func() bool {
						if isClosed(wake) {
							if !isClosed(done) {
								unsettled = true
							}
							return true
						}
						return false
					})
					if err == nil && unsettled {
						err = errors.New("cond observed wake closed before done closed")
					}
					errs <- err
				}()
			}
			for range 2 {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			<-done
		})
	})

	t.Run("after close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := NewCluster(ClusterConfig{Seed: 1, Nodes: 1})
			c.Close()
			if err := c.WaitUntil(t.Context(), func() bool { return true }); err != nil {
				t.Fatalf("WaitUntil with true cond after Close = %v, want nil", err)
			}
			cause := errors.New("canceled")
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			if err := c.WaitUntil(ctx, func() bool { return false }); !errors.Is(err, cause) {
				t.Fatalf("WaitUntil with canceled ctx after Close = %v, want %v", err, cause)
			}
		})
	})
}
