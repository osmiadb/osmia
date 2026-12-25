package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestWatchRun(t *testing.T) {
	NeedProcesses(t)
	s, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatalf("ResolveDefectSeed: %v", err)
	}
	res, runs, err := runWatchConcurrentLoop(t.Context(), t.TempDir(), s)
	if err != nil {
		t.Fatalf("runWatchConcurrentLoop: %v", err)
	}
	if runs != 1 {
		t.Fatalf("runs = %d, want 1", runs)
	}
	if len(res.Violations) != 0 {
		t.Fatalf("TestWatchRun violations = %+v", res.Violations)
	}
	if testport.Enabled {
		if res.Scenes == nil {
			t.Fatal("expected scenes map to be initialized")
		}
	}
}
