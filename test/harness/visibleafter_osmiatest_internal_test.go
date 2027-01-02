//go:build osmiatest

package harness

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestVisibleAfterKillFiresWithoutSchedule(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run VISIBLE AFTER kill fault test")
	}
	if !testport.Enabled {
		t.Skip("requires osmiatest control socket to pin boot clocks and hold promotions")
	}
	if !slices.ContainsFunc(faultVariants(FaultKill), func(v faultVariant) bool {
		return slices.Equal(v.scenes, []string{check.SceneVisibleAfterKill})
	}) {
		t.Fatalf("faultVariants(%q) has no variant requiring only %q", FaultKill, check.SceneVisibleAfterKill)
	}
	for _, seed := range []Seed{1, 2, 3} {
		t.Run(fmt.Sprintf("seed_%s", seed), func(t *testing.T) {
			res, injected, err := runServerFault(Context(t), t.TempDir(), planVisibleAfterKillRun(seed, nil))
			if err != nil {
				t.Fatalf("runServerFault(seed=%s): %v", seed, err)
			}
			if injected != 1 {
				t.Fatalf("injected = %d, want 1", injected)
			}
			if res.Killed != 1 {
				t.Fatalf("res.Killed = %d, want 1", res.Killed)
			}
			if len(res.Violations) != 0 {
				t.Fatalf("unexpected violations: %+v", res.Violations)
			}
			if got := res.Scenes[check.SceneVisibleAfterKill]; got < 2 {
				t.Fatalf("res.Scenes[%q] = %d, want >= 2; scenes=%+v", check.SceneVisibleAfterKill, got, res.Scenes)
			}
			t.Logf("seed=%s killed=%d %s=%d", seed, res.Killed, check.SceneVisibleAfterKill, res.Scenes[check.SceneVisibleAfterKill])
			assertNoScheduleHistory(t, res)
		})
	}
}

func assertNoScheduleHistory(t *testing.T, res *Result) {
	t.Helper()
	for _, c := range res.Consumes {
		if c.Control != nil && c.Control.Kind == workload.KindSchedule {
			t.Fatalf("unexpected %s control record: %+v", workload.KindSchedule, c.Control)
		}
	}
	for _, ev := range res.History {
		ev.Match(history.EventKindCases[struct{}]{
			InvokeEntry: func(history.InvokeEntryEvent) struct{} { return struct{}{} },
			InvokeRequest: func(k history.InvokeRequestEvent) struct{} {
				if ctrl, isCtrl := k.Request.Control(); isCtrl {
					if slices.Contains(strings.Fields(strings.ToUpper(ctrl.SQL)), workload.KindSchedule) {
						t.Fatalf("unexpected %s control request in history: %+v", workload.KindSchedule, ctrl)
					}
				}
				for _, st := range k.Request.Steps() {
					if slices.Contains(strings.Fields(strings.ToUpper(st.SQL)), workload.KindSchedule) {
						t.Fatalf("unexpected %s statement in history: %q", workload.KindSchedule, st.SQL)
					}
				}
				return struct{}{}
			},
			Step: func(k history.StepEvent) struct{} {
				if slices.Contains(strings.Fields(strings.ToUpper(k.Step.SQL)), workload.KindSchedule) {
					t.Fatalf("unexpected %s step in history: %q", workload.KindSchedule, k.Step.SQL)
				}
				return struct{}{}
			},
			EndEntry:   func(history.EndEntryEvent) struct{} { return struct{}{} },
			EndRequest: func(history.EndRequestEvent) struct{} { return struct{}{} },
		})
	}
}
