// Package workmeter provides deterministic two-size work-scaling checks for
// tests. It compares a caller-supplied work count at a small input size and a
// larger input size without wall-clock timers, allocation counters, or
// production hooks.
package workmeter

import (
	"math/bits"
	"testing"
)

// Sizes specifies the two input sizes passed to a work measurement callback.
// Small must be positive and Large must be strictly greater than Small.
type Sizes struct {
	Small int
	Large int
}

// Bound is a sealed scaling constraint between the work measured at Sizes.Small
// and Sizes.Large.
//
//sumtype:decl
type Bound interface {
	workBound()
}

// Flat asserts that large <= small + Slack using overflow-safe arithmetic.
// small may be zero so zero-work steady states can be checked directly.
type Flat struct {
	Slack uint64
}

func (Flat) workBound() {}

// Proportional asserts that large <= Factor * small using overflow-safe
// arithmetic. Factor and the measured small count must both be positive.
type Proportional struct {
	Factor uint64
}

func (Proportional) workBound() {}

// Check validates s and b, runs measure at s.Small and s.Large, logs both
// measurements, and fails tb if the measured counts violate b.
func Check(tb testing.TB, unit string, s Sizes, b Bound, measure func(n int) uint64) {
	tb.Helper()
	if s.Small <= 0 || s.Large <= s.Small {
		tb.Fatalf("%s: invalid sizes Small=%d Large=%d (want 0 < Small < Large)", unit, s.Small, s.Large)
	}
	if b == nil {
		tb.Fatalf("%s: nil work bound", unit)
	}
	if prop, ok := b.(Proportional); ok && prop.Factor == 0 {
		tb.Fatalf("%s: invalid proportional factor 0 (want > 0)", unit)
	}
	small := measure(s.Small)
	large := measure(s.Large)
	tb.Logf("%s: n=%d -> %d, n=%d -> %d", unit, s.Small, small, s.Large, large)
	switch bound := b.(type) {
	case Flat:
		if large > small && large-small > bound.Slack {
			tb.Fatalf("%s: large=%d exceeds flat bound small=%d + slack=%d (delta=%d)", unit, large, small, bound.Slack, large-small)
		}
	case Proportional:
		if small == 0 {
			tb.Fatalf("%s: small=%d for proportional bound factor=%d (want small > 0)", unit, small, bound.Factor)
		}
		hi, lo := bits.Mul64(bound.Factor, small)
		if hi == 0 && large > lo {
			tb.Fatalf("%s: large=%d exceeds proportional bound %d * %d = %d", unit, large, bound.Factor, small, lo)
		}
	default:
		tb.Fatalf("%s: unsupported work bound %T", unit, b)
	}
}
