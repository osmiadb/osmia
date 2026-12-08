package harness

import (
	"cmp"
	"slices"
	"testing"
)

func TestPlanFaultRunsPartitionsEveryRunOnce(t *testing.T) {
	base := FaultConfig{Seed: 424242, Size: CompletionSize}
	whole := planFaultRuns(base)
	wantCount := CompletionSize.Kills + CompletionSize.Corruptions + CompletionSize.ClockJumps + CompletionSize.Disconnects
	if diskFaultsBuilt {
		wantCount += CompletionSize.WriteFailures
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

	for _, total := range []int{1, 2, 3, 7, 8, 12, 16, 24} {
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
	for _, total := range []int{2, 3, 7, 8, 12, 16, 24} {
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
