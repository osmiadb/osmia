package chunkrunner

import (
	"context"

	"github.com/osmiadb/osmia/internal/background"
)

// YieldOutcome is the closed outcome set returned by YieldGate.Check.
//
//sumtype:decl
type YieldOutcome interface{ yieldOutcome() }

// YieldProceed indicates leadership is active and no configured pause or
// disk-full gate held the step.
type YieldProceed struct{}

// YieldHold indicates a gate held the step until Next.
type YieldHold struct{ Next background.Next }

// YieldPauseError indicates checking pause state returned Err.
type YieldPauseError struct{ Err error }

func (YieldProceed) yieldOutcome()    {}
func (YieldHold) yieldOutcome()       {}
func (YieldPauseError) yieldOutcome() {}

// YieldGate evaluates pre-step leadership, pause, and optional disk-full
// conditions before a background worker executes any chunk.
//
// Set IsShardPaused to nil when checking only global pause state, set
// IsDiskFull to nil when callers handle disk-full per job, and set IgnorePause
// only for test-only pause defects.
//
//exhaustruct:enforce
type YieldGate struct {
	Leading       func() bool
	IsPaused      func(ctx context.Context) (bool, error)
	IsShardPaused func(ctx context.Context) (bool, error)
	IsDiskFull    func() bool
	IgnorePause   bool
}

// Check evaluates gates in fixed order without holding caller locks during
// IsPaused or IsShardPaused. When pauseDue is non-nil and returns
// (false, hold), Check returns YieldHold{Next: hold} without probing pause
// state. clearPause runs when non-nil after pause checks succeed and before
// returning YieldHold for a paused state.
func (g YieldGate) Check(ctx context.Context, pauseDue func() (bool, background.Next), clearPause func()) YieldOutcome {
	if g.Leading == nil || !g.Leading() {
		return YieldHold{Next: background.Idle()}
	}
	if !g.IgnorePause {
		if pauseDue != nil {
			if due, hold := pauseDue(); !due {
				return YieldHold{Next: hold}
			}
		}
		paused, err := g.IsPaused(ctx)
		if err == nil && !paused && g.IsShardPaused != nil {
			paused, err = g.IsShardPaused(ctx)
		}
		if err != nil {
			return YieldPauseError{Err: err}
		}
		if clearPause != nil {
			clearPause()
		}
		if paused {
			return YieldHold{Next: background.Idle()}
		}
	}
	if g.IsDiskFull != nil && g.IsDiskFull() {
		return YieldHold{Next: background.Idle()}
	}
	return YieldProceed{}
}
