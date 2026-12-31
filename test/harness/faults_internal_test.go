package harness

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestPlanFaultRunsPartitionsEveryRunOnce(t *testing.T) {
	base := FaultConfig{Seed: 424242, Size: CompletionSize}
	whole := planFaultRuns(base)
	wantCount := CompletionSize.Kills + CompletionSize.Corruptions + CompletionSize.ClockJumps + CompletionSize.Disconnects
	if diskFaultsBuilt {
		wantCount += CompletionSize.WriteFailures + CompletionSize.DiskFulls
	}
	if testport.Enabled {
		wantCount += CompletionSize.BackupDestinations + CompletionSize.JWKS
	}
	if len(whole) != wantCount {
		t.Fatalf("planFaultRuns planned %d runs, want %d", len(whole), wantCount)
	}
	order := func(a, b faultRun) int {
		return cmp.Or(
			cmp.Compare(a.fault, b.fault),
			cmp.Compare(a.variant, b.variant),
			cmp.Compare(a.seed, b.seed),
			cmp.Compare(a.name, b.name),
		)
	}
	wantSorted := slices.Clone(whole)
	slices.SortFunc(wantSorted, order)

	for _, total := range []int{1, 2, 3, 7, 8, 12, 16, 24, 32, 48} {
		var combined []faultRun
		crashSum := 0
		for idx := range total {
			cfg := base
			cfg.Part = FaultPart{Index: idx, Total: total}
			partRuns := planFaultRuns(cfg)
			combined = append(combined, partRuns...)
			crashSum += partShare(CompletionSize.CrashPoints, idx, total)
		}
		if crashSum != CompletionSize.CrashPoints {
			t.Errorf("total=%d: partShare sum = %d, want %d", total, crashSum, CompletionSize.CrashPoints)
		}
		slices.SortFunc(combined, order)
		if !slices.Equal(combined, wantSorted) {
			t.Errorf("total=%d: combined part runs (%d) did not match whole plan (%d)", total, len(combined), len(wantSorted))
		}
	}
}

// TestPlanFaultRunsGivesEachPartAnEqualShareOfEachVariant checks that the
// parts of a run of the faults have the same mix of runs. The variants of a
// fault take very different times, so a part with more runs of the slow
// variants takes much longer than the others.
func TestPlanFaultRunsGivesEachPartAnEqualShareOfEachVariant(t *testing.T) {
	type key struct {
		fault   string
		variant int
	}
	base := FaultConfig{Seed: 424242, Size: CompletionSize}
	for _, total := range []int{2, 3, 7, 8, 12, 16, 24, 32, 48} {
		shares := map[key][]int{}
		var sizes []int
		for idx := range total {
			cfg := base
			cfg.Part = FaultPart{Index: idx, Total: total}
			runs := planFaultRuns(cfg)
			sizes = append(sizes, len(runs))
			for _, fr := range runs {
				k := key{fr.fault, fr.variant}
				if shares[k] == nil {
					shares[k] = make([]int, total)
				}
				shares[k][idx]++
			}
		}
		if lo, hi := slices.Min(sizes), slices.Max(sizes); hi-lo > 1 {
			t.Errorf("total=%d: the parts have from %d to %d runs, want a difference of at most 1", total, lo, hi)
		}
		for k, counts := range shares {
			if lo, hi := slices.Min(counts), slices.Max(counts); hi-lo > 1 {
				t.Errorf("total=%d: the parts have from %d to %d runs of the %s variant %d, want a difference of at most 1", total, lo, hi, k.fault, k.variant)
			}
		}
	}
}

// TestRunFaultsRunsEachCrashKindInTheParts runs the crash points of the
// short size and of the completion size, whole and in parts, with stubs of
// the kinds of the scenarios. The stub of the scenario in the process has
// more points than the short size and fewer than the share of a part of the
// completion size, and the stub of the scenario on a server has more points
// than the completion size. The parts as a whole run each kind, and each
// part reaches its share of the size.
func TestRunFaultsRunsEachCrashKindInTheParts(t *testing.T) {
	if !diskFaultsBuilt {
		t.Skip("the crash points need the test-only build")
	}
	points := []int{20, 15720}
	stubs := slices.Clone(crashKinds)
	if len(stubs) != len(points) {
		t.Fatalf("the harness has %d kinds of the crash points, want %d", len(stubs), len(points))
	}
	for k := range stubs {
		stubs[k].run = func(context.Context, string, Seed, int, []string) (*Result, int, error) {
			return &Result{Scenes: check.Scenes{}}, points[k], nil
		}
	}
	saved := crashKinds
	crashKinds = stubs
	t.Cleanup(func() { crashKinds = saved })
	for _, size := range []Size{{CrashPoints: 1}, {CrashPoints: CompletionSize.CrashPoints}} {
		for _, total := range []int{1, 2, 3, 32} {
			checkCrashKindsInParts(t, size, total)
		}
	}
}

// checkCrashKindsInParts runs the crash points of size in total parts, and
// fails the test unless the parts as a whole run each kind, and each part
// reaches its share of the size.
func checkCrashKindsInParts(t *testing.T, size Size, total int) {
	t.Helper()
	scenarios := map[string]int{}
	for idx := range total {
		part := FaultPart{Index: idx, Total: total}
		rep, err := RunFaults(t.Context(), FaultConfig{Seed: 424242, Root: t.TempDir(), Size: size, Part: part})
		if err != nil {
			t.Fatal(err)
		}
		if share := partShare(size.CrashPoints, idx, total); rep.Injected[FaultCrashPoint] < share {
			t.Errorf("part %s of %d crash points injected %d, want at least its share %d", part, size.CrashPoints, rep.Injected[FaultCrashPoint], share)
		}
		for kind, n := range rep.CrashScenarios {
			scenarios[kind] += n
		}
	}
	for _, kind := range CrashKinds("") {
		if scenarios[kind] == 0 {
			t.Errorf("%d parts of %d crash points ran no scenario of the kind %q, want at least one; they ran %v", total, size.CrashPoints, kind, scenarios)
		}
	}
}

func TestPlanFaultRunsPreservesPriorFaultSeeds(t *testing.T) {
	withoutJWKS := CompletionSize
	withoutJWKS.JWKS = 0
	withoutBackupAndJWKS := withoutJWKS
	withoutBackupAndJWKS.BackupDestinations = 0
	for _, total := range []int{1, 48} {
		for idx := range total {
			part := FaultPart{Index: idx, Total: total}
			wantNoJWKS := planFaultRuns(FaultConfig{Seed: 424242, Size: withoutJWKS, Part: part})
			got := planFaultRuns(FaultConfig{Seed: 424242, Size: CompletionSize, Part: part})
			gotNoJWKS := slices.DeleteFunc(slices.Clone(got), func(fr faultRun) bool {
				return fr.fault == FaultJWKS
			})
			if !slices.Equal(gotNoJWKS, wantNoJWKS) {
				t.Fatalf("part %s: prior fault runs shifted after appending %s (got %d, want %d)", part, FaultJWKS, len(gotNoJWKS), len(wantNoJWKS))
			}
			wantNoBackupAndJWKS := planFaultRuns(FaultConfig{Seed: 424242, Size: withoutBackupAndJWKS, Part: part})
			gotNoBackupAndJWKS := slices.DeleteFunc(slices.Clone(gotNoJWKS), func(fr faultRun) bool {
				return fr.fault == FaultBackupDestination
			})
			if !slices.Equal(gotNoBackupAndJWKS, wantNoBackupAndJWKS) {
				t.Fatalf("part %s: prior fault runs shifted after appending %s (got %d, want %d)", part, FaultBackupDestination, len(gotNoBackupAndJWKS), len(wantNoBackupAndJWKS))
			}
		}
	}
}

// haltingClock is a clock that each of its first ticks readings of the wall
// time moves by 1 ms, and that stands after them.
type haltingClock struct {
	ticks   int
	elapsed time.Duration
}

func (c *haltingClock) WallNow() clock.Wall {
	t := workload.ClockStart.Add(c.elapsed)
	if c.ticks > 0 {
		c.ticks--
		c.elapsed += time.Millisecond
	}
	return clock.WallOf(t)
}

func (c *haltingClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(c.elapsed) }

// TestClockFaultsLifeSpansItsWallReadings checks that the record of a clock
// with jumps has no less monotonic time than the wall time between its first
// and last reading, over a clock that a reading of the wall time moves.
func TestClockFaultsLifeSpansItsWallReadings(t *testing.T) {
	faults := newClockFaultsFor(Seed(1), clockPatternAheadAndBack)
	c := faults.Clock(&haltingClock{ticks: 8})
	for range 16 {
		c.WallNow()
	}
	lc := faults.lifeClock(1)
	if span := lc.WallEnd.Sub(lc.WallStart); lc.MonoElapsed < span {
		t.Fatalf("monotonic time %s is shorter than the wall span %s", lc.MonoElapsed, span)
	}
}

// TestStartLifeClockSpansItsWallReadings checks that the record of a life has
// no less monotonic time than the wall time between its start and end, over a
// clock that the reading of the wall time at the start moves.
func TestStartLifeClockSpansItsWallReadings(t *testing.T) {
	clk := &haltingClock{ticks: 1}
	l := &serverLives{}
	monoStart := l.startLifeClock(0, clk, false, false)
	l.finishLifeClock(0, clk.WallNow().Time(), clk.MonoNow().Sub(monoStart), 0, opt.None[workload.LifeEndLSNs]())
	lc := l.lifeClocks[0]
	if span := lc.WallEnd.Sub(lc.WallStart); lc.MonoElapsed < span {
		t.Fatalf("monotonic time %s is shorter than the wall span %s", lc.MonoElapsed, span)
	}
}

// TestRecorderLifeElapsedMono checks that the monotonic time and the date of a
// recorded event are read on the clock that gave the start of its life, over a
// clock whose readings are far from those of the operating system.
func TestRecorderLifeElapsedMono(t *testing.T) {
	clk := &haltingClock{}
	r := &recorder{}
	monoStart := clk.MonoNow()
	r.startLife(0, clk, monoStart)
	clk.elapsed += 3 * time.Second
	if err := r.step(0, 0, history.Step{}); err != nil {
		t.Fatal(err)
	}
	if got, want := r.timings()[0].Mono, clk.MonoNow().Sub(monoStart); got != want {
		t.Fatalf("monotonic time of the event = %s, want %s", got, want)
	}
	if got, want := r.timings()[0].Wall, clk.WallNow().Time(); !got.Equal(want) {
		t.Fatalf("date of the event = %s, want %s", got, want)
	}
}

// TestClockRunAcceptsTheDatesAtTheEndOfItsLife runs a seed whose last entry
// has a date at the last reading of the clock.
func TestClockRunAcceptsTheDatesAtTheEndOfItsLife(t *testing.T) {
	res, injected, err := clockRun(Context(t), t.TempDir(), Seed(17919174449422006103), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if injected != 1 || len(res.Violations) != 0 {
		t.Fatalf("injected = %d, violations = %v, want 1 and none", injected, res.Violations)
	}
}
