package harness_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
)

func TestSeedSelection(t *testing.T) {
	const drawnSeed harness.Seed = 987654321
	fixed := harness.FixedSeeds()
	if len(fixed) == 0 {
		t.Fatal("FixedSeeds() is empty")
	}
	stubNew := func(calls *int) func() harness.Seed {
		return func() harness.Seed {
			*calls++
			return drawnSeed
		}
	}

	t.Run("short_run", func(t *testing.T) {
		var calls int
		got, drawn, err := resolveShortRunSeeds("", stubNew(&calls))
		if err != nil {
			t.Fatalf("empty -seed returned error: %v", err)
		}
		if drawn || calls != 0 {
			t.Fatalf("empty -seed drew a random seed: drawn=%t calls=%d", drawn, calls)
		}
		if !slices.Equal(got, fixed) {
			t.Fatalf("empty -seed returned %v, want FixedSeeds %v", got, fixed)
		}

		calls = 0
		got, drawn, err = resolveShortRunSeeds("new", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=new returned error: %v", err)
		}
		if !drawn || calls != 1 {
			t.Fatalf("-seed=new drawn=%t calls=%d, want true, 1", drawn, calls)
		}
		if !slices.Equal(got, []harness.Seed{drawnSeed}) {
			t.Fatalf("-seed=new returned %v, want [%s]", got, drawnSeed)
		}

		calls = 0
		got, drawn, err = resolveShortRunSeeds("42", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=42 returned error: %v", err)
		}
		if drawn || calls != 0 {
			t.Fatalf("-seed=42 drew a random seed: drawn=%t calls=%d", drawn, calls)
		}
		if !slices.Equal(got, []harness.Seed{42}) {
			t.Fatalf("-seed=42 returned %v, want [42]", got)
		}

		calls = 0
		if _, _, err := resolveShortRunSeeds("not-a-seed", stubNew(&calls)); err == nil {
			t.Fatal("invalid -seed returned nil error, want parse error")
		} else if calls != 0 {
			t.Fatalf("invalid -seed called newSeed %d times, want 0", calls)
		}
	})

	t.Run("defect", func(t *testing.T) {
		var calls int
		got, err := harness.ResolveDefectSeed("", stubNew(&calls))
		if err != nil {
			t.Fatalf("empty -seed returned error: %v", err)
		}
		if calls != 0 || got != fixed[0] {
			t.Fatalf("empty -seed returned (%s, calls=%d), want (%s, 0)", got, calls, fixed[0])
		}

		calls = 0
		got, err = harness.ResolveDefectSeed("new", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=new returned error: %v", err)
		}
		if calls != 1 || got != drawnSeed {
			t.Fatalf("-seed=new returned (%s, calls=%d), want (%s, 1)", got, calls, drawnSeed)
		}

		calls = 0
		got, err = harness.ResolveDefectSeed("42", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=42 returned error: %v", err)
		}
		if calls != 0 || got != 42 {
			t.Fatalf("-seed=42 returned (%s, calls=%d), want (42, 0)", got, calls)
		}

		calls = 0
		if _, err := harness.ResolveDefectSeed("invalid", stubNew(&calls)); err == nil {
			t.Fatal("invalid -seed returned nil error, want parse error")
		} else if calls != 0 {
			t.Fatalf("invalid -seed called newSeed %d times, want 0", calls)
		}
	})

	t.Run("completion", func(t *testing.T) {
		var calls int
		got, err := resolveCompletionSeed("", stubNew(&calls))
		if err != nil {
			t.Fatalf("empty -seed returned error: %v", err)
		}
		if calls != 1 || got != drawnSeed {
			t.Fatalf("empty -seed returned (%s, calls=%d), want (%s, 1)", got, calls, drawnSeed)
		}

		calls = 0
		got, err = resolveCompletionSeed("new", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=new returned error: %v", err)
		}
		if calls != 1 || got != drawnSeed {
			t.Fatalf("-seed=new returned (%s, calls=%d), want (%s, 1)", got, calls, drawnSeed)
		}

		calls = 0
		got, err = resolveCompletionSeed("42", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=42 returned error: %v", err)
		}
		if calls != 0 || got != 42 {
			t.Fatalf("-seed=42 returned (%s, calls=%d), want (42, 0)", got, calls)
		}

		calls = 0
		if _, err := resolveCompletionSeed("invalid", stubNew(&calls)); err == nil {
			t.Fatal("invalid -seed returned nil error, want parse error")
		} else if calls != 0 {
			t.Fatalf("invalid -seed called newSeed %d times, want 0", calls)
		}
	})
}

func TestCompletionConfigAndReportMerge(t *testing.T) {
	const drawnSeed harness.Seed = 777777
	var calls int
	stubNew := func() harness.Seed {
		calls++
		return drawnSeed
	}

	seed, part, err := resolveCompletionConfig("", "", stubNew)
	if err != nil || seed != drawnSeed || part != (harness.FaultPart{}) || calls != 1 {
		t.Fatalf("empty flags = (%s, %+v, %v, calls=%d), want (%s, zero, nil, 1)", seed, part, err, calls, drawnSeed)
	}

	calls = 0
	seed, part, err = resolveCompletionConfig("12345", "1/4", stubNew)
	if err != nil || seed != 12345 || part != (harness.FaultPart{Index: 1, Total: 4}) || calls != 0 {
		t.Fatalf("part 1/4 = (%s, %+v, %v, calls=%d), want (12345, 1/4, nil, 0)", seed, part, err, calls)
	}

	for _, tc := range []struct {
		seed, part string
	}{
		{"", "0/2"},
		{"new", "0/2"},
		{"bad", "0/2"},
		{"42", "2/2"},
		{"42", "-1/2"},
		{"42", "0/0"},
	} {
		calls = 0
		if _, _, err := resolveCompletionConfig(tc.seed, tc.part, stubNew); err == nil {
			t.Errorf("resolveCompletionConfig(%q, %q) succeeded, want an error", tc.seed, tc.part)
		} else if calls != 0 {
			t.Errorf("resolveCompletionConfig(%q, %q) called newSeed %d times, want 0", tc.seed, tc.part, calls)
		}
	}

	t.Run("merge_valid", func(t *testing.T) {
		dir := t.TempDir()
		const wantSeed harness.Seed = 18446744073709551600
		kinds := harness.CrashKinds("")
		for k := range 3 {
			rep := &harness.FaultReport{
				Seed: wantSeed,
				Runs: k + 1,
				Injected: map[string]int{
					harness.FaultKill:              10 * (k + 1),
					harness.FaultBackupDestination: 2 * (k + 1),
					harness.FaultJWKS:              3 * (k + 1),
				},
				CrashScenarios: map[string]int{kinds[k%len(kinds)]: k + 1},
				Scenes:         check.Scenes{check.SceneUnknown: uint64(k + 1)},
			}
			err := writeCompletionPartReport(filepath.Join(dir, fmt.Sprintf("part-%d.json", k)), wantSeed, harness.FaultPart{Index: k, Total: 3}, rep)
			if err != nil {
				t.Fatal(err)
			}
		}
		merged, total, err := mergeCompletionPartReports(dir)
		if err != nil {
			t.Fatal(err)
		}
		wantCrash := map[string]int{}
		for k := range 3 {
			wantCrash[kinds[k%len(kinds)]] += k + 1
		}
		if total != 3 || merged.Seed != wantSeed || merged.Runs != 6 || merged.Injected[harness.FaultKill] != 60 || merged.Injected[harness.FaultBackupDestination] != 12 || merged.Injected[harness.FaultJWKS] != 18 || !maps.Equal(merged.CrashScenarios, wantCrash) || merged.Scenes[check.SceneUnknown] != 6 {
			t.Fatalf("unexpected merged report: total=%d seed=%s runs=%d injected=%v crash scenarios=%v scenes=%v", total, merged.Seed, merged.Runs, merged.Injected, merged.CrashScenarios, merged.Scenes)
		}
	})

	t.Run("merge_errors", func(t *testing.T) {
		if _, _, err := mergeCompletionPartReports(t.TempDir()); err == nil {
			t.Error("empty directory succeeded, want an error")
		}

		missingDir := t.TempDir()
		rep := &harness.FaultReport{Seed: 1, Runs: 1, Injected: map[string]int{harness.FaultKill: 1}, Scenes: check.Scenes{}}
		if err := writeCompletionPartReport(filepath.Join(missingDir, "p0.json"), 1, harness.FaultPart{Index: 0, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(missingDir); err == nil {
			t.Error("missing part 1/2 succeeded, want an error")
		}

		dupDir := t.TempDir()
		if err := writeCompletionPartReport(filepath.Join(dupDir, "a.json"), 1, harness.FaultPart{Index: 0, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if err := writeCompletionPartReport(filepath.Join(dupDir, "b.json"), 1, harness.FaultPart{Index: 0, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(dupDir); err == nil {
			t.Error("duplicate part 0/2 succeeded, want an error")
		}

		seedMismatchDir := t.TempDir()
		if err := writeCompletionPartReport(filepath.Join(seedMismatchDir, "a.json"), 1, harness.FaultPart{Index: 0, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if err := writeCompletionPartReport(filepath.Join(seedMismatchDir, "b.json"), 2, harness.FaultPart{Index: 1, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(seedMismatchDir); err == nil {
			t.Error("mismatched seeds succeeded, want an error")
		}

		totalMismatchDir := t.TempDir()
		if err := writeCompletionPartReport(filepath.Join(totalMismatchDir, "a.json"), 1, harness.FaultPart{Index: 0, Total: 2}, rep); err != nil {
			t.Fatal(err)
		}
		if err := writeCompletionPartReport(filepath.Join(totalMismatchDir, "b.json"), 1, harness.FaultPart{Index: 1, Total: 3}, rep); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(totalMismatchDir); err == nil {
			t.Error("mismatched totals succeeded, want an error")
		}

		unknownFaultDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(unknownFaultDir, "a.json"), []byte(`{"seed":"1","part_index":0,"part_total":1,"runs":1,"injected":{"bogus":1},"scenes":{}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(unknownFaultDir); err == nil {
			t.Error("unknown fault name succeeded, want an error")
		}

		unknownKindDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(unknownKindDir, "a.json"), []byte(`{"seed":"1","part_index":0,"part_total":1,"runs":1,"injected":{},"crash_scenarios":{"bogus":1},"scenes":{}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(unknownKindDir); err == nil {
			t.Error("unknown kind of the crash points succeeded, want an error")
		}

		negBackupDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(negBackupDir, "a.json"), []byte(`{"seed":"1","part_index":0,"part_total":1,"runs":1,"injected":{"backup_destination":-1},"crash_scenarios":{},"scenes":{}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(negBackupDir); err == nil {
			t.Error("negative backup_destination count succeeded, want an error")
		}

		negJWKSDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(negJWKSDir, "a.json"), []byte(`{"seed":"1","part_index":0,"part_total":1,"runs":1,"injected":{"jwks":-1},"crash_scenarios":{},"scenes":{}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mergeCompletionPartReports(negJWKSDir); err == nil {
			t.Error("negative jwks count succeeded, want an error")
		}
	})
}
