package chunkrunner

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestKeyedBackoffAbsoluteUntilWhenElapsedLarge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		if _, err := clk.Advance(10 * time.Minute); err != nil {
			t.Fatal(err)
		}
		base := 100 * time.Millisecond
		b := NewKeyedBackoff[int](base, time.Minute)
		gen := b.Gen()
		now := ex.Elapsed()
		wantAt := now + base
		delay, applied := b.RecordExp(gen, 1, now)
		if !applied || delay != base {
			t.Fatalf("RecordExp = (%v, %t), want (%v, true)", delay, applied, base)
		}
		if got := b.NextIdle(now); got != background.Until(wantAt) {
			t.Fatalf("NextIdle(%v) = %+v, want Until(%v)", now, got, wantAt)
		}
		if got := b.NextAfter(time.Second, now, now); got != background.Until(wantAt) {
			t.Fatalf("NextAfter(1s, %v, %v) = %+v, want Until(%v)", now, now, got, wantAt)
		}
		if got := b.NextAfter(50*time.Millisecond, now, now); got != background.After(50*time.Millisecond) {
			t.Fatalf("NextAfter(50ms, %v, %v) = %+v, want After(50ms)", now, now, got)
		}

		// Verify a real executor task waits until wantAt without busy-spinning.
		var steps atomic.Int32
		task := ex.Register("backoff probe", background.Autonomous, func(context.Context) (background.Next, error) {
			steps.Add(1)
			return b.NextIdle(ex.Elapsed()), nil
		}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = task.Close() }()
		task.Wake()
		ex.RunUntilQuiet()
		if got := steps.Load(); got != 1 {
			t.Fatalf("initial steps = %d, want 1", got)
		}
		backgroundtest.RunFor(t, ex, clk, base-time.Millisecond)
		if got := steps.Load(); got != 1 {
			t.Fatalf("steps before deadline = %d, want 1 (busy-spin detected)", got)
		}
		backgroundtest.RunFor(t, ex, clk, time.Millisecond)
		if got := steps.Load(); got != 2 {
			t.Fatalf("steps at deadline = %d, want 2", got)
		}
	})
}

func TestKeyedBackoffGenerationFenceAndRecordFixedStreakReset(t *testing.T) {
	b := NewKeyedBackoff[string](100*time.Millisecond, time.Second)
	gen0 := b.Gen()

	// Escalate streak to 3 (100ms, 200ms, 400ms).
	d1, ok := b.RecordExp(gen0, "k", 0)
	if !ok || d1 != 100*time.Millisecond {
		t.Fatalf("d1 = (%v, %t), want (100ms, true)", d1, ok)
	}
	d2, ok := b.RecordExp(gen0, "k", 100*time.Millisecond)
	if !ok || d2 != 200*time.Millisecond {
		t.Fatalf("d2 = (%v, %t), want (200ms, true)", d2, ok)
	}
	// RecordFixed resets streak to 0 and sets notBefore = at + delay.
	if !b.RecordFixed(gen0, "k", 500*time.Millisecond, 25*time.Millisecond) {
		t.Fatal("RecordFixed returned false for current generation")
	}
	if b.Due("k", 524*time.Millisecond) || !b.Due("k", 525*time.Millisecond) {
		t.Fatal("RecordFixed deadline mismatch")
	}
	dAfterFixed, ok := b.RecordExp(gen0, "k", 525*time.Millisecond)
	if !ok || dAfterFixed != 100*time.Millisecond {
		t.Fatalf("RecordExp after RecordFixed = (%v, %t), want (100ms, true) with reset streak", dAfterFixed, ok)
	}

	// ResetTerm bumps generation and clears entries; stale mutations must fail closed.
	gen1 := b.ResetTerm()
	if gen1 != gen0+1 {
		t.Fatalf("ResetTerm gen = %d, want %d", gen1, gen0+1)
	}
	if !b.Due("k", 0) {
		t.Fatal("ResetTerm did not clear backoff entry")
	}
	if delay, applied := b.RecordExp(gen0, "k", 0); applied || delay != 0 {
		t.Fatalf("stale RecordExp = (%v, %t), want (0, false)", delay, applied)
	}
	if b.RecordFixed(gen0, "k", 0, time.Second) {
		t.Fatal("stale RecordFixed applied after ResetTerm")
	}
	if !b.RecordFixed(gen1, "live", 0, time.Second) {
		t.Fatal("current-gen RecordFixed rejected")
	}
	b.Clear(gen0, "live")
	if b.Due("live", 0) {
		t.Fatal("stale Clear removed current-gen entry")
	}
	b.DeleteFunc(gen0, func(string) bool { return true })
	if b.Due("live", 0) {
		t.Fatal("stale DeleteFunc removed current-gen entry")
	}
	b.DeleteFunc(gen1, func(k string) bool { return k == "live" })
	if !b.Due("live", 0) {
		t.Fatal("current-gen DeleteFunc did not remove matching entry")
	}
}

func TestAdaptiveBudgetGrowthHalvingAndEscalation(t *testing.T) {
	var b AdaptiveBudget
	if got := b.MaxRows(4096); got != 4096 {
		t.Fatalf("default MaxRows = %d, want 4096", got)
	}
	b.OnTooLarge(4096)
	if got := b.MaxRows(4096); got != 2048 {
		t.Fatalf("after OnTooLarge = %d, want 2048", got)
	}
	b.Grow(4096, 4096, 512)
	if got := b.MaxRows(4096); got != 2560 {
		t.Fatalf("after Grow from 2048 = %d, want 2560", got)
	}
	b = AdaptiveBudget{}
	for range 4 {
		b.OnTooLarge(4096)
	}
	if got := b.MaxRows(4096); got != 256 {
		t.Fatalf("after 4x OnTooLarge = %d, want 256", got)
	}
	b.Grow(4096, 4096, 512)
	if got := b.MaxRows(4096); got != 384 {
		t.Fatalf("after Grow from 256 = %d, want 384", got)
	}
	b = AdaptiveBudget{maxRows: 4000}
	b.Grow(4096, 4096, 512)
	if got := b.MaxRows(4096); got != 4096 {
		t.Fatalf("after capped Grow = %d, want 4096", got)
	}

	b = AdaptiveBudget{}
	if b.OnConflict(4, 2) || b.MaxRows(4) != 2 || b.SingleConflicts() != 0 {
		t.Fatalf("1st conflict (4->2): %+v", b)
	}
	if b.OnConflict(4, 2) || b.MaxRows(4) != 1 || b.SingleConflicts() != 0 {
		t.Fatalf("2nd conflict (2->1): %+v", b)
	}
	if b.OnConflict(4, 2) || b.SingleConflicts() != 1 {
		t.Fatalf("1st single conflict: %+v", b)
	}
	if b.OnConflict(4, 2) || b.SingleConflicts() != 2 {
		t.Fatalf("2nd single conflict: %+v", b)
	}
	if !b.OnConflict(4, 2) || b.SingleConflicts() != 3 {
		t.Fatalf("3rd single conflict did not escalate: %+v", b)
	}
	b.Grow(4, 4, 2)
	if b.SingleConflicts() != 0 || b.MaxRows(4) != 2 {
		t.Fatalf("Grow did not clear singleConflicts: %+v", b)
	}
	b.OnConflict(4, 2)
	b.OnConflict(4, 2)
	if b.SingleConflicts() != 1 {
		t.Fatalf("expected 1 single conflict before OnTooLarge: %+v", b)
	}
	b.OnTooLarge(4)
	if b.SingleConflicts() != 0 || b.MaxRows(4) != 1 {
		t.Fatalf("OnTooLarge did not clear singleConflicts: %+v", b)
	}
}

func TestScanCapShrinksAndStopsAtOneRegardlessOfScannedRows(t *testing.T) {
	var c ScanCap
	if c.Current().IsSome() {
		t.Fatalf("zero ScanCap = %+v, want None", c.Current())
	}
	if !c.ShrinkOnTooLarge(8) || c.Current() != opt.Some(4) {
		t.Fatalf("shrink from uncapped(8) = %+v, want Some(4)", c.Current())
	}
	// curCap=4 <= scannedRows/2=4 -> halves curCap to 2.
	if !c.ShrinkOnTooLarge(8) || c.Current() != opt.Some(2) {
		t.Fatalf("shrink from cap 4 with scanned=8 = %+v, want Some(2)", c.Current())
	}
	if !c.ShrinkOnTooLarge(1) || c.Current() != opt.Some(1) {
		t.Fatalf("shrink from cap 2 with scanned=1 = %+v, want Some(1)", c.Current())
	}
	for _, scanned := range []int{0, 1, 2, 100} {
		if c.ShrinkOnTooLarge(scanned) {
			t.Fatalf("ShrinkOnTooLarge(%d) returned true at cap 1", scanned)
		}
		if c.Current() != opt.Some(1) {
			t.Fatalf("cap mutated at terminal 1: %+v", c.Current())
		}
	}
	c.Reset()
	if c.Current().IsSome() {
		t.Fatalf("after Reset = %+v, want None", c.Current())
	}
	if !c.ShrinkOnTooLarge(0) || c.Current() != opt.Some(1) {
		t.Fatalf("shrink from uncapped(0) = %+v, want Some(1)", c.Current())
	}
	if c.ShrinkOnTooLarge(100) {
		t.Fatal("ShrinkOnTooLarge(100) returned true after uncapped(0)->1")
	}
}

func TestYieldGateOrder(t *testing.T) {
	ctx := t.Context()
	sentinel := errors.New("pause probe failed")
	alwaysDue := func() (bool, background.Next) { return true, background.Next{} }
	noopClear := func() {}

	// Not leading holds idle without calling pause probe.
	var pauseCalls int
	g := NewYieldGate(
		func() bool { return false },
		func(context.Context) (bool, error) {
			pauseCalls++
			return false, nil
		},
	).WithDiskFull(func() bool { return true })
	if out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: noopClear}); out != (YieldHold{Next: background.Idle()}) || pauseCalls != 0 {
		t.Fatalf("not leading = (%+v, pauseCalls=%d), want (Idle, 0)", out, pauseCalls)
	}

	// Pause backoff not due holds with caller's hold without probing pause.
	hold := background.Until(5 * time.Second)
	g = NewYieldGate(
		func() bool { return true },
		func(context.Context) (bool, error) {
			pauseCalls++
			return false, nil
		},
	)
	if out := g.Check(ctx, PauseGate{Due: func() (bool, background.Next) { return false, hold }, Clear: noopClear}); out != (YieldHold{Next: hold}) || pauseCalls != 0 {
		t.Fatalf("pause backoff = (%+v, pauseCalls=%d), want (%+v, 0)", out, pauseCalls, hold)
	}

	// Pause error returns YieldPauseError without calling clearPause.
	cleared := 0
	g = NewYieldGate(
		func() bool { return true },
		func(context.Context) (bool, error) { return false, sentinel },
	)
	out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: func() { cleared++ }})
	pe, ok := out.(YieldPauseError)
	if !ok || !errors.Is(pe.Err, sentinel) || cleared != 0 {
		t.Fatalf("pause err = (%+v, cleared=%d), want sentinel and cleared=0", out, cleared)
	}

	// Global pause holds idle after clearing pause backoff, with disk-full disabled.
	g = NewYieldGate(
		func() bool { return true },
		func(context.Context) (bool, error) { return true, nil },
	)
	if out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: func() { cleared++ }}); out != (YieldHold{Next: background.Idle()}) || cleared != 1 {
		t.Fatalf("global paused = (%+v, cleared=%d), want (Idle, 1)", out, cleared)
	}

	// Shard pause holds idle after clearing pause backoff, with disk-full disabled.
	g = NewYieldGate(
		func() bool { return true },
		func(context.Context) (bool, error) { return false, nil },
	).WithShardPause(func(context.Context) (bool, error) { return true, nil })
	if out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: func() { cleared++ }}); out != (YieldHold{Next: background.Idle()}) || cleared != 2 {
		t.Fatalf("shard paused = (%+v, cleared=%d), want (Idle, 2)", out, cleared)
	}

	// Disk full holds idle; IgnorePause bypasses pause probes only.
	noPauseCall := func(context.Context) (bool, error) {
		t.Fatal("pause probe called with IgnorePause=true")
		return false, nil
	}
	g = NewYieldGate(func() bool { return true }, noPauseCall).
		WithShardPause(noPauseCall).
		WithDiskFull(func() bool { return true }).
		WithIgnorePause(true)
	if out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: noopClear}); out != (YieldHold{Next: background.Idle()}) {
		t.Fatalf("disk full = %+v, want Idle", out)
	}
	g = NewYieldGate(func() bool { return true }, noPauseCall).
		WithShardPause(noPauseCall).
		WithIgnorePause(true)
	if out := g.Check(ctx, PauseGate{Due: alwaysDue, Clear: noopClear}); out != (YieldProceed{}) {
		t.Fatalf("proceed = %+v, want YieldProceed", out)
	}
}

func TestWorkKeyedBackoffAndTableTTLFlatIdle(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) {
			var postDeadlineRuns int
			workmeter.Check(t, "premature_backed_off_exec_"+mode, sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				const badKey = 999
				var premature uint64
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					ex := backgroundtest.New(t, clk)
					if mode == "warm" {
						if _, err := clk.Advance(10 * time.Minute); err != nil {
							t.Fatal(err)
						}
					}
					b := NewKeyedBackoff[int](100*time.Millisecond, time.Minute)
					gen := b.Gen()
					start := ex.Elapsed()
					at := start + 100*time.Millisecond
					if mode == "warm" {
						b.RecordFixed(gen, badKey, start, 100*time.Millisecond)
					} else {
						if _, ok := b.RecordExp(gen, badKey, start); !ok {
							t.Fatal("RecordExp failed")
						}
					}
					healthy := make([]int, n)
					for i := range n {
						healthy[i] = i + 1
					}
					all := append(healthy, badKey)
					step := func() background.Next {
						now := ex.Elapsed()
						for _, k := range all {
							if !b.Due(k, now) {
								continue
							}
							if k == badKey {
								if now < at {
									premature++
								} else {
									postDeadlineRuns++
									b.Clear(gen, badKey)
								}
							}
						}
						return b.NextIdle(now)
					}
					next := step()
					if next != background.Until(at) {
						t.Errorf("next = %+v, want Until(%v)", next, at)
					}
					if _, err := clk.Advance(50 * time.Millisecond); err != nil {
						t.Fatal(err)
					}
					next = step()
					if next != background.Until(at) {
						t.Errorf("mid-backoff next = %+v, want Until(%v)", next, at)
					}
					// Positive post-deadline control so zero premature count cannot pass vacuously.
					if _, err := clk.Advance(50 * time.Millisecond); err != nil {
						t.Fatal(err)
					}
					step()
				})
				return premature
			})
			if postDeadlineRuns != 2 {
				t.Fatalf("postDeadlineRuns = %d, want 2 (small and large)", postDeadlineRuns)
			}
		})
	}
}

func TestExpDelayBoundsAndOverflow(t *testing.T) {
	if got := ExpDelay(0, time.Second, 1); got != 0 {
		t.Fatalf("zero base = %v, want 0", got)
	}
	if got := ExpDelay(time.Second, time.Second, 0); got != 0 {
		t.Fatalf("zero streak = %v, want 0", got)
	}
	if got := ExpDelay(time.Hour, 10*time.Second, 2); got != time.Hour {
		t.Fatalf("max < base = %v, want %v", got, time.Hour)
	}
	maxDur := time.Duration(1<<62 + 17)
	if got := ExpDelay(1<<61, maxDur, 5); got != maxDur {
		t.Fatalf("overflow-prone ExpDelay = %v, want %v", got, maxDur)
	}
}
