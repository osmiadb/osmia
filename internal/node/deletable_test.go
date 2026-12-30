package node

import (
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
)

type wallShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) Now() time.Time {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.Now().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

func TestNodeUptimeDeletablePersistsAndMissingStartsAtW(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		t0 := ids.EpochMicrosOf(sc.Now()).Time()
		mem := vfs.NewMem()
		h, _, _ := testHalter()

		// New DB starts right with D = W = t0.
		n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		// Step W ahead by 10 days: D must not follow immediately.
		sc.setOffset(10 * 24 * time.Hour)
		if got := n.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
			t.Fatalf("after +10d step on new DB: DeletableUpTo = %v, want %v", got.Time(), t0)
		}
		// Clean close persists D = t0 (10 days behind W).
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("clean close: %v", err)
		}

		// Reopen with the uptime file intact: D stays 10 days behind W.
		n2, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("reopen node: %v", err)
		}
		if got := n2.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
			t.Fatalf("reopened with uptime file: DeletableUpTo = %v, want persisted D=%v", got.Time(), t0)
		}
		if err := n2.Close(t.Context(), false); err != nil {
			t.Fatalf("close n2: %v", err)
		}

		// Remove uptime file (restore/clone): D starts at W (t0 + 10d).
		if err := mem.Remove(filepath.Join("data", uptime.FileName)); err != nil {
			t.Fatal(err)
		}
		n3, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: sc, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("reopen without uptime file: %v", err)
		}
		wantW := t0.Add(10 * 24 * time.Hour)
		if got := n3.uptime.DeletableUpTo(); got != ids.EpochMicrosOf(wantW) {
			t.Fatalf("reopened without uptime file: DeletableUpTo = %v, want W=%v", got.Time(), wantW)
		}
		if err := n3.Close(t.Context(), false); err != nil {
			t.Fatalf("close n3: %v", err)
		}
	})
}
