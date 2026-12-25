package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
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
	requiredOracle := []string{
		watchcheck.SceneCausalReadChecked,
		watchcheck.SceneGapCommitCaught,
		watchcheck.SceneSharedChangeCaught,
		watchcheck.SceneCatalogChangeCaught,
		watchcheck.SceneTransientChangeCaught,
		watchcheck.SceneAuthEvictionChecked,
		watchcheck.SceneKillWatchChecked,
		fencecheck.SceneFenceEvictedWatch,
	}
	for _, sc := range requiredOracle {
		if res.Scenes[sc] == 0 {
			t.Errorf("expected oracle scene %q > 0, got %+v", sc, res.Scenes)
		}
	}
	if testport.Enabled {
		for _, sc := range []string{testport.WatchShardApplied, testport.WatchRefApplied} {
			if res.Scenes[sc] == 0 {
				t.Errorf("expected child testport scene %q > 0, got %+v", sc, res.Scenes)
			}
		}
	}
}
