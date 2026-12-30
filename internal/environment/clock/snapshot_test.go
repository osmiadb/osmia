package clock

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type lockProbeBase struct {
	monoHook  func()
	monoCalls atomic.Int64
	wallCalls atomic.Int64
	mono      Mono
	wall      Wall
}

func (c *lockProbeBase) WallNow() Wall {
	c.wallCalls.Add(1)
	return c.wall
}

func (c *lockProbeBase) MonoNow() Mono {
	c.monoCalls.Add(1)
	if c.monoHook != nil {
		c.monoHook()
	}
	return c.mono
}

// TestElapsedSnapshotNowHoldsVirtualLock verifies that Virtual.elapsedSnapshotNow
// reads elapsed, mono, and frozen under a single lock acquisition without calling
// base.WallNow or reading base.MonoNow twice.
func TestElapsedSnapshotNowHoldsVirtualLock(t *testing.T) {
	for _, mode := range []string{"following", "resumed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := &lockProbeBase{
					wall: WallOf(time.Unix(1000, 0).UTC()),
					mono: MonoFromElapsed(10 * time.Second),
				}
				v := NewVirtual(base)
				if mode == "resumed" {
					v.Freeze()
					v.Unfreeze()
				}
				before := ElapsedSnapshotNow(v)
				base.monoCalls.Store(0)
				base.wallCalls.Store(0)

				var probed atomic.Bool
				base.monoHook = func() {
					if !probed.CompareAndSwap(false, true) {
						return
					}
					if v.mu.TryLock() {
						v.mu.Unlock()
						t.Error("Virtual.elapsedSnapshotNow called base.MonoNow without holding v.mu")
					}
				}

				snap := ElapsedSnapshotNow(v)
				if !probed.Load() {
					t.Fatal("base.MonoNow hook did not run")
				}
				if got := base.wallCalls.Load(); got != 0 {
					t.Fatalf("Virtual.elapsedSnapshotNow called base.WallNow %d times, want 0", got)
				}
				if got := base.monoCalls.Load(); got != 1 {
					t.Fatalf("Virtual.elapsedSnapshotNow called base.MonoNow %d times, want 1", got)
				}
				if snap != before {
					t.Fatalf("snapshot mismatch: got %+v, want %+v", snap, before)
				}
				const delta = 10 * time.Minute
				if _, err := v.Advance(delta); err != nil {
					t.Fatalf("Advance(%s): %v", delta, err)
				}
				after := ElapsedSnapshotNow(v)
				if after.Elapsed.Sub(snap.Elapsed) != delta || after.Mono.Sub(snap.Mono) != delta {
					t.Fatalf("after Advance(%s): elapsed+%s mono+%s, want both +%s",
						delta, after.Elapsed.Sub(snap.Elapsed), after.Mono.Sub(snap.Mono), delta)
				}

				// The call counts above do not see a snapshot that takes the
				// lock once for each value. Move the clock during the base
				// reading, while v.mu is held: one instant moves both values by
				// the same amount.
				var moved atomic.Bool
				base.monoHook = func() {
					if !moved.CompareAndSwap(false, true) {
						return
					}
					v.advance += delta
					v.monoAt = v.monoAt.Add(delta)
				}
				during := ElapsedSnapshotNow(v)
				if !moved.Load() {
					t.Fatal("base.MonoNow hook did not move the clock")
				}
				if during.Elapsed.Sub(after.Elapsed) != delta || during.Mono.Sub(after.Mono) != delta {
					t.Fatalf("clock moved by %s during the snapshot: elapsed+%s mono+%s, want both +%s",
						delta, during.Elapsed.Sub(after.Elapsed), during.Mono.Sub(after.Mono), delta)
				}
			})
		})
	}
}
