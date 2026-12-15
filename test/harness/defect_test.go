//go:build osmiatest

package harness_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

// TestModelCheckReportsADefectThatEveryStateMachineRepeats runs the load of a
// fixed seed with a defect of the State Machine in how it writes a layer.
// Every State Machine of the process has the defect, so the replay and the
// history check, which apply the entries through a State Machine, build the
// same wrong state, and report nothing. The model check reports it, and so
// does the check of the views of the run, which compares them with the same
// model.
func TestModelCheckReportsADefectThatEveryStateMachineRepeats(t *testing.T) {
	for _, tc := range []struct {
		defect   string
		contains string
	}{
		{"wrong_table_value", "the table / state layer has a value of"},
		{"wrong_stream_event", "of the stream layer is not the event"},
	} {
		t.Run(tc.defect, func(t *testing.T) {
			testport.SetDefect(tc.defect, true)
			t.Cleanup(func() { testport.SetDefect(tc.defect, false) })
			res, err := harness.Run(harness.Context(t), harness.Config{Seed: harness.FixedSeeds()[0], LogLayer: harness.Mem, Root: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			ops, err := history.Ops(res.History)
			if err != nil {
				t.Fatal(err)
			}
			hv, err := check.CheckHistory(ops, res.Commits, res.Live)
			if err != nil {
				t.Fatal(err)
			}
			if len(hv) > 0 {
				t.Errorf("the history check through the State Machine reported %v", hv)
			}
			if rv := check.CheckReplay(res.Live, res.Replays); len(rv) > 0 {
				t.Errorf("the replay check reported %v", rv)
			}
			mv := history.CheckModel(res.Commits, res.Live.LSN, res.Layers)
			if len(mv) == 0 {
				t.Fatal("the model check reported no violation for the defect")
			}
			for _, v := range mv {
				if v.Invariant != "TX-2" || !strings.Contains(v.Message, tc.contains) {
					t.Errorf("violation %q is not of TX-2, or does not say %q", v, tc.contains)
				}
			}
			for _, v := range res.Violations {
				if !slices.Contains(mv, v) && (v.Check != history.CheckNameEngine || v.Invariant != "SE-2") {
					t.Errorf("the run found the violation %q, which is neither of the model check nor of the check of the views", v)
				}
			}
			if res.Kept == "" {
				t.Errorf("the run found %d violations and was not kept", len(res.Violations))
			}
		})
	}
}
