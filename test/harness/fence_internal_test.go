package harness

import (
	"testing"
)

// TestFenceRun runs the run of the fences (fenceRun) with no fault, with the
// first fixed seed, or the seed of -seed. It passes when the run reports no
// violation, and when each scene of FenceRunSceneNames happens.
func TestFenceRun(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	res, err := FenceRun(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	t.Logf("scenes of the run of the fences of the seed %s: %v", seed, res.Scenes)
	if missing := res.Scenes.Missing(FenceRunSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the fences did not happen in the run of the seed %s", missing, seed)
	}
}
