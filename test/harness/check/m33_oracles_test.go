package check_test

import (
	"testing"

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
}
