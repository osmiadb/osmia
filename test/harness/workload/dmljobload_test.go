package workload_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestDMLJobPlanParsesAndCoversLifecycle(t *testing.T) {
	for _, st := range workload.DMLJobCreateSteps() {
		if _, err := syntax.Parse(st.SQL); err != nil {
			t.Fatalf("DMLJobCreateSteps SQL %q failed to parse: %v", st.SQL, err)
		}
	}
	for _, st := range workload.DMLJobSetupSteps() {
		if _, err := syntax.Parse(st.SQL); err != nil {
			t.Fatalf("DMLJobSetupSteps SQL %q failed to parse: %v", st.SQL, err)
		}
	}
	plan := workload.DMLJobPlan(workload.DMLJobConfig{})
	if len(plan) != 9 {
		t.Fatalf("DMLJobPlan len = %d, want 9", len(plan))
	}
	seenKind := map[workload.DMLJobOpKind]bool{}
	seenCtrl := map[history.JobControlAction]bool{}
	for i, sp := range plan {
		seenKind[sp.Kind] = true
		parsed, err := syntax.Parse(sp.SQL)
		if err != nil {
			t.Fatalf("plan[%d] (%s) failed to parse: %v", i, sp.SQL, err)
		}
		if act, ok := sp.ControlAction.Get(); ok {
			seenCtrl[act] = true
			if _, ok := parsed.Statement.(*syntax.JobControl); !ok {
				t.Fatalf("plan[%d] (%s) parsed as %T, want *syntax.JobControl", i, sp.SQL, parsed.Statement)
			}
			continue
		}
		if _, ok := parsed.Statement.(*syntax.StartJob); !ok {
			t.Fatalf("plan[%d] (%s) parsed as %T, want *syntax.StartJob", i, sp.SQL, parsed.Statement)
		}
	}
	for _, want := range []workload.DMLJobOpKind{
		workload.DMLJobOpGlobalUpdate,
		workload.DMLJobOpGlobalInsertSelect,
		workload.DMLJobOpGlobalDeleteWithHook,
		workload.DMLJobOpSingleTenantUpdate,
		workload.DMLJobOpCrossTenantUpdate,
		workload.DMLJobOpPause,
		workload.DMLJobOpResume,
		workload.DMLJobOpKill,
	} {
		if !seenKind[want] {
			t.Errorf("DMLJobPlan missing op kind %d", want)
		}
	}
	for _, want := range []history.JobControlAction{
		history.JobControlPause,
		history.JobControlResume,
		history.JobControlKill,
	} {
		if !seenCtrl[want] {
			t.Errorf("DMLJobPlan missing control action %s", want)
		}
	}
	cSQL, sSQL, stSQL, dSQL := workload.DMLJobDropCascadeWitness("w_tbl", "t0")
	for _, sql := range []string{cSQL, sSQL, stSQL, dSQL} {
		if _, err := syntax.Parse(sql); err != nil {
			t.Fatalf("DMLJobDropCascadeWitness SQL %q failed to parse: %v", sql, err)
		}
	}
	if _, ok := workload.StreamSpecOf(workload.DMLJobDeleteStream); !ok {
		t.Fatalf("StreamSpecOf(%q) missing", workload.DMLJobDeleteStream)
	}
}
