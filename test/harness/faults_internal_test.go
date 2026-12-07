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

	for _, total := range []int{1, 2, 3, 7, 8, 16} {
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
