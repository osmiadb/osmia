package seats

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

type monoSeatClock struct {
	mu   sync.Mutex
	wall time.Time
	mono time.Duration
}

func (c *monoSeatClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall)
}

func (c *monoSeatClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *monoSeatClock) jumpWallBackAndAdvanceMono(back, fwd time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(-back)
	c.mono += fwd
}

func TestSeatWaitDurationIgnoresBackwardWallJump(t *testing.T) {
	t.Run("waitForGrant", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := &monoSeatClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
			p := NewPool(clk, 1)
			s1 := NewStatement()
			p.mu.Lock()
			p.free = 0
			w := &waiter{ch: make(chan struct{}, 1), stmt: s1, granted: true}
			s1.enterCompute()
			p.mu.Unlock()

			start := clk.MonoNow()
			clk.jumpWallBackAndAdvanceMono(time.Hour, 40*time.Millisecond)
			w.ch <- struct{}{}
			waited, err := p.waitForGrant(t.Context(), w, start, nil)
			if err != nil {
				t.Fatalf("waitForGrant: %v", err)
			}
			if waited != 40*time.Millisecond {
				t.Fatalf("waitForGrant waited = %s, want 40ms", waited)
			}
		})
	})

	t.Run("cancelWait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := &monoSeatClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
			p := NewPool(clk, 1)
			s1 := NewStatement()
			p.mu.Lock()
			p.free = 0
			w := &waiter{ch: make(chan struct{}, 1), stmt: s1}
			p.enqueueLocked(w)
			s1.enterWait()
			p.mu.Unlock()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			start := clk.MonoNow()
			clk.jumpWallBackAndAdvanceMono(time.Hour, 40*time.Millisecond)
			waited, err := p.waitForGrant(ctx, w, start, nil)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelWait err = %v, want context.Canceled", err)
			}
			if waited != 40*time.Millisecond {
				t.Fatalf("cancelWait waited = %s, want 40ms", waited)
			}
		})
	})
}
