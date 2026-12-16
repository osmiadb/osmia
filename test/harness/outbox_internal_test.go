//go:build osmiatest

package harness

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
)

// TestOutboxRun runs the run of the outboxes (OutboxRun) with no fault, with
// the first fixed seed, or the seed of -seed. It passes when the run
// reports no violation, and when each scene of check.OutboxSceneNames and of
// OutboxRefusalSceneNames happens.
func TestOutboxRun(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	res, err := OutboxRun(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	t.Logf("scenes of the run of the outboxes of the seed %s: %v", seed, res.Scenes)
	if missing := res.Scenes.Missing(slices.Concat(check.OutboxSceneNames, OutboxRefusalSceneNames)); len(missing) > 0 {
		t.Errorf("the scenes %v of the outboxes did not happen in the run of the seed %s", missing, seed)
	}
}
