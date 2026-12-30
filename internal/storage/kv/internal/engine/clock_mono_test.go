package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

type monoTickClock struct {
	mu   sync.Mutex
	wall time.Time
	mono time.Duration
}

func (c *monoTickClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall)
}

func (c *monoTickClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *monoTickClock) shift(wallDelta, monoDelta time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(wallDelta)
	c.mono += monoDelta
}

func TestEngineTickWithoutLiveTimelineIgnoresWallJumps(t *testing.T) {
	clk := &monoTickClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	o := Options{FS: vfs.NewMem(), Dir: dir, Fixed: testFixed(), Group: firstByte, Clock: clk}
	e := mustOpen(t, o)

	clk.shift(-time.Hour, 50*time.Millisecond)
	want := base.UptimeOrigin().Add(50 * time.Millisecond)
	if got := e.tick(); !got.Equal(want) {
		t.Fatalf("e.tick() after wall -1h and mono +50ms = %v, want %v", got, want)
	}

	clk.shift(time.Hour, 0)
	if got := e.tick(); !got.Equal(want) {
		t.Fatalf("e.tick() after wall +1h and mono +0 = %v, want %v", got, want)
	}
}
