package harness_test

import (
	"fmt"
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
