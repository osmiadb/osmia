package harness_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness"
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
		got, err := resolveDefectSeed("", stubNew(&calls))
		if err != nil {
			t.Fatalf("empty -seed returned error: %v", err)
		}
		if calls != 0 || got != fixed[0] {
			t.Fatalf("empty -seed returned (%s, calls=%d), want (%s, 0)", got, calls, fixed[0])
		}

		calls = 0
		got, err = resolveDefectSeed("new", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=new returned error: %v", err)
		}
		if calls != 1 || got != drawnSeed {
			t.Fatalf("-seed=new returned (%s, calls=%d), want (%s, 1)", got, calls, drawnSeed)
		}

		calls = 0
		got, err = resolveDefectSeed("42", stubNew(&calls))
		if err != nil {
			t.Fatalf("-seed=42 returned error: %v", err)
		}
		if calls != 0 || got != 42 {
			t.Fatalf("-seed=42 returned (%s, calls=%d), want (42, 0)", got, calls)
		}

		calls = 0
		if _, err := resolveDefectSeed("invalid", stubNew(&calls)); err == nil {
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

// TestTheShortRunPartsTakeEachFixedSeedOnce checks that the parts k/n of
// the fixed seeds, for k from 0 to n-1, take each fixed seed once, and that
// -short-part refuses a part that is not k/n with 0 <= k < n.
func TestTheShortRunPartsTakeEachFixedSeedOnce(t *testing.T) {
	fixed := harness.FixedSeeds()
	for n := 1; n <= len(fixed)+1; n++ {
		var all []harness.Seed
		for k := range n {
			part, err := shortRunPart(fixed, fmt.Sprintf("%d/%d", k, n))
			if err != nil {
				t.Fatalf("the part %d/%d: %v", k, n, err)
			}
			all = append(all, part...)
		}
		slices.Sort(all)
		want := slices.Sorted(slices.Values(fixed))
		if !slices.Equal(all, want) {
			t.Errorf("the parts of %d take the seeds %v, want each fixed seed once: %v", n, all, want)
		}
	}
	for _, part := range []string{"", "2/2", "-1/2", "0/0", "1", "a/b", "0/2x", "01/2"} {
		if _, err := shortRunPart(fixed, part); err == nil {
			t.Errorf("the part %q was taken, want an error", part)
		}
	}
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
		for k := range 3 {
			rep := &harness.FaultReport{
				Seed:     wantSeed,
				Runs:     k + 1,
				Injected: map[string]int{harness.FaultKill: 10 * (k + 1)},
				Scenes:   harness.Scenes{harness.SceneUnknown: uint64(k + 1)},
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
		if total != 3 || merged.Seed != wantSeed || merged.Runs != 6 || merged.Injected[harness.FaultKill] != 60 || merged.Scenes[harness.SceneUnknown] != 6 {
			t.Fatalf("unexpected merged report: total=%d seed=%s runs=%d injected=%v scenes=%v", total, merged.Seed, merged.Runs, merged.Injected, merged.Scenes)
		}
	})

	t.Run("merge_errors", func(t *testing.T) {
		if _, _, err := mergeCompletionPartReports(t.TempDir()); err == nil {
			t.Error("empty directory succeeded, want an error")
		}

		missingDir := t.TempDir()
		rep := &harness.FaultReport{Seed: 1, Runs: 1, Injected: map[string]int{harness.FaultKill: 1}, Scenes: harness.Scenes{}}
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
	})
}

func TestShortRunPartReportsMergeToEveryFixedSeed(t *testing.T) {
	fixed := harness.FixedSeeds()
	write := func(t *testing.T, dir, name, part string, seeds []harness.Seed, scene string) {
		t.Helper()
		err := writeShortPartReport(filepath.Join(dir, name), part, seeds, harness.Scenes{scene + "_server": 1}, harness.Scenes{scene: 1})
		if err != nil {
			t.Fatal(err)
		}
	}
	partSeeds := func(t *testing.T, part string) []harness.Seed {
		t.Helper()
		seeds, err := shortRunPart(fixed, part)
		if err != nil {
			t.Fatal(err)
		}
		return seeds
	}

	dir := t.TempDir()
	write(t, dir, "part-0.json", "0/2", partSeeds(t, "0/2"), "a")
	write(t, dir, "part-1.json", "1/2", partSeeds(t, "1/2"), "b")
	servers, all, parts, err := mergeShortPartReports(dir)
	if err != nil {
		t.Fatal(err)
	}
	if parts != 2 || servers["a_server"] != 1 || servers["b_server"] != 1 || all["a"] != 1 || all["b"] != 1 {
		t.Errorf("the merge = (%v, %v, %d), want the scenes of both parts of 2", servers, all, parts)
	}

	if err := writeShortPartReport(filepath.Join(t.TempDir(), "r.json"), "", fixed, harness.Scenes{}, harness.Scenes{}); err == nil {
		t.Error("a report without -short-part was written, want an error")
	}
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, dir string)
	}{
		{"no report", func(t *testing.T, dir string) {}},
		{"a missing part", func(t *testing.T, dir string) {
			write(t, dir, "part-0.json", "0/2", partSeeds(t, "0/2"), "a")
		}},
		{"a part twice", func(t *testing.T, dir string) {
			write(t, dir, "part-0.json", "0/2", partSeeds(t, "0/2"), "a")
			write(t, dir, "part-0-again.json", "0/2", partSeeds(t, "0/2"), "a")
		}},
		{"parts of two splits", func(t *testing.T, dir string) {
			write(t, dir, "part-0.json", "0/2", partSeeds(t, "0/2"), "a")
			write(t, dir, "part-1.json", "1/3", partSeeds(t, "1/3"), "b")
		}},
		{"other seeds than the fixed seeds of the part", func(t *testing.T, dir string) {
			write(t, dir, "part-0.json", "0/2", partSeeds(t, "1/2"), "a")
			write(t, dir, "part-1.json", "1/2", partSeeds(t, "1/2"), "b")
		}},
		{"not a part", func(t *testing.T, dir string) {
			write(t, dir, "part-0.json", "2/2", partSeeds(t, "0/2"), "a")
		}},
		{"an unknown field", func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, "part-0.json"), []byte(`{"part":"0/1","other":1}`), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.write(t, dir)
			if _, _, _, err := mergeShortPartReports(dir); err == nil {
				t.Error("the reports were merged, want an error")
			}
		})
	}
}
