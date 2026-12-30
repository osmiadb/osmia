package journalroom

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type monoTestClock struct {
	mu   sync.Mutex
	wall time.Time
	mono time.Duration
}

func (c *monoTestClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall)
}

func (c *monoTestClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *monoTestClock) jumpWallBackAndAdvanceMono(back, fwd time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(-back)
	c.mono += fwd
}

func TestWaitDurationIgnoresBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := &monoTestClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		opened := make(chan struct{})
		attempts := 0
		var waited time.Duration
		var appendErr error
		w := testworkers.Start(1, func(int) error {
			_, waited, appendErr = Append(t.Context(), Signals{MonoNow: clk.MonoNow}, func(context.Context) (logentry.Appended, error) {
				attempts++
				if attempts == 1 {
					return logentry.Full{Opened: opened}, nil
				}
				return logentry.Accepted{Ticket: logentry.NewTicket(1, 3)}, nil
			})
			return nil
		})
		synctest.Wait()
		clk.jumpWallBackAndAdvanceMono(time.Hour, 75*time.Millisecond)
		close(opened)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if appendErr != nil {
			t.Fatalf("Append: %v", appendErr)
		}
		if waited != 75*time.Millisecond {
			t.Fatalf("waited = %s, want 75ms", waited)
		}
	})
}
