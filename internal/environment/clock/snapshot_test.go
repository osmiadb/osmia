package clock

import (
	"testing"
	"time"
)

type lockProbeBase struct {
	monoHook func()
	mono     Mono
	wall     Wall
}

func (c *lockProbeBase) WallNow() Wall { return c.wall }
func (c *lockProbeBase) MonoNow() Mono {
	if c.monoHook != nil {
		c.monoHook()
	}
	return c.mono
}

func TestElapsedSnapshotNowHoldsVirtualLock(t *testing.T) {
	for _, mode := range []string{"following", "resumed"} {
		t.Run(mode, func(t *testing.T) {
			base := &lockProbeBase{
				wall: WallOf(time.Unix(1000, 0).UTC()),
				mono: MonoFromElapsed(10 * time.Second),
			}
			v := NewVirtual(base)
			if mode == "resumed" {
				v.Freeze()
				v.Unfreeze()
			}
			probed := false
			base.monoHook = func() {
				probed = true
				if v.mu.TryLock() {
					v.mu.Unlock()
					t.Error("Virtual.elapsedSnapshotNow called base.MonoNow without holding v.mu")
				}
			}
			_ = ElapsedSnapshotNow(v)
			if !probed {
				t.Fatal("base.MonoNow hook did not run")
			}
		})
	}
}
