//go:build osmiatest

package harness

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
)

// TestScheduleScenes runs the run of the Schedules that fills sc_full
// (ScheduleBufferRun) with the first fixed seed, or the seed of -seed. It
// passes when the run reports no violation, and when each scene of
// ScheduleBufferSceneNames happens: the runs of the faults do not fill
// sc_full.
func TestScheduleScenes(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	res, _, err := ScheduleBufferRun(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	if missing := res.Scenes.Missing(check.ScheduleBufferSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the wait for room of a Schedule did not happen in the run of the seed %s", missing, seed)
	}
}
