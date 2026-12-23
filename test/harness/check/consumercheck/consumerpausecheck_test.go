package consumercheck

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Instance-wide PAUSE/RESUME BACKGROUND controls are checked by quiescecheck
// and hold no Consumer or Queue delivery window in consumercheck. Sending two
// PAUSEs with changed=true and a RESUME with changed=false would fail EV-10 if
// KindBackground were not filtered out.
func TestTheChecksOfThePausesLeaveTheControlsOfBackgroundOut(t *testing.T) {
	h := keepPauseRules(t)
	for _, c := range []struct {
		action  string
		changed bool
	}{
		{workload.ActionPause, true},
		{workload.ActionPause, true},
		{workload.ActionResume, false},
	} {
		h.events++
		h.record(history.ConsumeRecord{Kind: history.ConsumeControl, Control: &history.ControlRecord{
			Action: c.action, Kind: workload.KindBackground, Invoked: h.events, Before: len(h.consumes), Outcome: history.OK, Changed: c.changed,
		}})
	}
	if vs := h.pauseViolations(); len(vs) > 0 {
		t.Fatalf("the checks of the pauses found violations in the controls of BACKGROUND: %v", vs)
	}
}
