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

// PauseGate holds the caller's pause-backoff probe and clear callbacks.
// Every field is required.
//
//exhaustruct:enforce
type PauseGate struct {
	Due   func() (bool, background.Next)
	Clear func()
}

func noPause(context.Context) (bool, error) { return false, nil }
func notDiskFull() bool                     { return false }

// YieldGate evaluates pre-step leadership, pause, and optional disk-full
// conditions before a background worker executes any chunk.
// Construct with NewYieldGate and attach optional checks with WithShardPause,
// WithDiskFull, and WithIgnorePause.
type YieldGate struct {
	leading       func() bool
	isPaused      func(ctx context.Context) (bool, error)
	isShardPaused func(ctx context.Context) (bool, error)
	isDiskFull    func() bool
	ignorePause   bool
}

// NewYieldGate returns a YieldGate that checks leading and global pause state
// with no shard-pause or disk-full check.
func NewYieldGate(leading func() bool, isPaused func(ctx context.Context) (bool, error)) YieldGate {
	return YieldGate{
		leading:       leading,
		isPaused:      isPaused,
		isShardPaused: noPause,
		isDiskFull:    notDiskFull,
	}
}

// WithShardPause returns a copy of g that checks isShardPaused after global
// pause reports false.
func (g YieldGate) WithShardPause(isShardPaused func(ctx context.Context) (bool, error)) YieldGate {
	g.isShardPaused = isShardPaused
	return g
}

// WithDiskFull returns a copy of g that holds idle when isDiskFull reports true.
func (g YieldGate) WithDiskFull(isDiskFull func() bool) YieldGate {
	g.isDiskFull = isDiskFull
	return g
}

// WithIgnorePause returns a copy of g that bypasses pause probes when ignore is
// true. Use only for test-only pause defects.
func (g YieldGate) WithIgnorePause(ignore bool) YieldGate {
	g.ignorePause = ignore
	return g
}

// Check evaluates gates in fixed order without holding caller locks during
// pause probes. When pause.Due returns (false, hold), Check returns
// YieldHold{Next: hold} without probing pause state. pause.Clear runs after
// pause checks succeed and before returning YieldHold for a paused state.
func (g YieldGate) Check(ctx context.Context, pause PauseGate) YieldOutcome {
	if !g.leading() {
		return YieldHold{Next: background.Idle()}
	}
	if !g.ignorePause {
		if due, hold := pause.Due(); !due {
			return YieldHold{Next: hold}
		}
		paused, err := g.isPaused(ctx)
		if err == nil && !paused {
			paused, err = g.isShardPaused(ctx)
		}
		if err != nil {
			return YieldPauseError{Err: err}
		}
		pause.Clear()
		if paused {
			return YieldHold{Next: background.Idle()}
		}
	}
	if g.isDiskFull() {
		return YieldHold{Next: background.Idle()}
	}
	return YieldProceed{}
}
