package check_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
)

func TestM33OracleSceneNamesAreUniqueDisjointAndCopied(t *testing.T) {
	seen := map[string]string{}
	for _, src := range []struct {
		name string
		fn   func() []string
	}{
		{name: "completedcheck", fn: completedcheck.SceneNames},
		{name: "statscheck", fn: statscheck.SceneNames},
	} {
		names := src.fn()
		if len(names) == 0 {
			t.Fatalf("%s.SceneNames() is empty", src.name)
		}
		for _, n := range names {
			if n == "" {
				t.Fatalf("%s.SceneNames() contains an empty name", src.name)
			}
			if prev, dup := seen[n]; dup {
				t.Fatalf("scene %q appears in both %s and %s", n, prev, src.name)
			}
			seen[n] = src.name
		}
		orig := names[0]
		names[0] = "mutated"
		if got := src.fn()[0]; got != orig {
			t.Fatalf("%s.SceneNames() returned shared slice: got %q, want %q", src.name, got, orig)
		}
	}

	m33 := check.M33SceneNames()
	if len(m33) != 9 {
		t.Fatalf("check.M33SceneNames() len = %d, want 9: %v", len(m33), m33)
	}
	m33Seen := map[string]bool{}
	all := slices.Concat(completedcheck.SceneNames(), statscheck.SceneNames())
	for _, n := range m33 {
		if m33Seen[n] {
			t.Fatalf("check.M33SceneNames() duplicates %q", n)
		}
		m33Seen[n] = true
		if !slices.Contains(all, n) {
			t.Fatalf("check.M33SceneNames() contains %q missing from completedcheck/statscheck", n)
		}
	}
	orig := m33[0]
	m33[0] = "mutated"
	if got := check.M33SceneNames()[0]; got != orig {
		t.Fatalf("check.M33SceneNames() returned shared slice: got %q, want %q", got, orig)
	}
}
