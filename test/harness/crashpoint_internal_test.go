//go:build osmiatest

package harness

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestCrashPointReportsAnAcknowledgedEntryThatTheCrashLost moves each event
// of the history of a scenario to the start of the recording, as a WAL that
// acknowledges entries before it syncs them would. A crash at the start then
// keeps no entry, and the check reports each acknowledged entry as lost.
func TestCrashPointReportsAnAcknowledgedEntryThatTheCrashLost(t *testing.T) {
	sc, err := recordScenario(Context(t), 5, crashRunOf(5))
	if err != nil {
		t.Fatal(err)
	}
	for i := range sc.rec.marks {
		sc.rec.marks[i] = 0
	}
	vs, _, err := checkCrash(Context(t), sc, 0, crashFate{name: "lose what is not durable", crash: func() vfs.Crash { return vfs.LoseUnsynced }})
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) == 0 {
		t.Fatal("the check reported no violation for the acknowledged entries that the crash lost")
	}
	for _, v := range vs {
		if v.Invariant != "TX-1" || !strings.Contains(v.Message, "is not committed") {
			t.Errorf("violation %q is not of TX-1, or does not say that an entry is not committed", v)
		}
	}
}

func TestCrashPointRunChecksEveryBoundary(t *testing.T) {
	res, points, err := runCrashPoints(Context(t), t.TempDir(), 9, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Errorf("the crash points found %v", res.Violations)
	}
	if points < 2 || res.Scenes[check.SceneTableAndStream] == 0 {
		t.Errorf("the run checked %d crash points, and counted the scenes %v, want the boundaries of a recording with entries", points, res.Scenes)
	}
}
