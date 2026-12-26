//go:build osmiatest

package checkpointer

import (
	"context"
	"sync"
	"sync/atomic"
)

type faultHooks struct {
	holdMu    sync.Mutex
	holdCount int
	holdCh    chan struct{}
	afterCut  atomic.Pointer[func()]
}

func (h *faultHooks) waitIfHeld(ctx context.Context) error {
	for {
		h.holdMu.Lock()
		ch := h.holdCh
		h.holdMu.Unlock()
		if ch == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (h *faultHooks) onAfterCut() {
	if fn := h.afterCut.Load(); fn != nil {
		(*fn)()
	}
}

// HoldStage pauses the background checkpoint stage before it consumes pending
// triggers or cuts the CommitLog, returning a function that releases the hold.
func (c *Checkpointer) HoldStage() func() {
	c.hooks.holdMu.Lock()
	if c.hooks.holdCount == 0 {
		c.hooks.holdCh = make(chan struct{})
	}
	c.hooks.holdCount++
	c.hooks.holdMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.hooks.holdMu.Lock()
			c.hooks.holdCount--
			if c.hooks.holdCount == 0 {
				close(c.hooks.holdCh)
				c.hooks.holdCh = nil
			}
			c.hooks.holdMu.Unlock()
		})
	}
}

// SetAfterCutHook installs or clears a hook invoked by the background
// checkpoint stage immediately after Cut returns and before waiting on
// WaitApplied or acquiring turn.
func (c *Checkpointer) SetAfterCutHook(fn func()) {
	if fn == nil {
		c.hooks.afterCut.Store(nil)
		return
	}
	c.hooks.afterCut.Store(&fn)
}
