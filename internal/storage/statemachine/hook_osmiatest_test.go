//go:build osmiatest

package statemachine_test

import (
	"slices"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestCommitStageHooksFireInOrder(t *testing.T) {
	var mu sync.Mutex
	var stages []statemachine.CommitStage
	record := func(s statemachine.CommitStage) {
		mu.Lock()
		stages = append(stages, s)
		mu.Unlock()
	}
	take := func() []statemachine.CommitStage {
		mu.Lock()
		defer mu.Unlock()
		out := append([]statemachine.CommitStage(nil), stages...)
		stages = nil
		return out
	}

	statemachine.SetCommitHook(record)
	defer statemachine.SetCommitHook(nil)

	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
		StreamSegmentSize: smallSegments,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// Entry 1 has both stream and columnar mutations, exercising
	// StageAfterStreamMutate -> StageAfterPublishBefore -> StageAfterTablesWrite.
	applyAll(t, m, entry{
		at: t0,
		mutations: []logentry.Mutation{
			emit(1, 0, "e0", "e1", "e2"),
			appendRows(7, "a", 1, 1),
			appendRows(7, "b", 1, 2),
		},
	})
	got := take()
	wantApply := []statemachine.CommitStage{
		statemachine.StageAfterStreamMutate,
		statemachine.StageAfterPublishBefore,
		statemachine.StageAfterTablesWrite,
	}
	if !slices.Equal(got, wantApply) {
		t.Fatalf("Apply stages = %v, want %v", got, wantApply)
	}

	// Delete tenant "a" so a Columnar rewrite step is planned, then run and
	// commit it to exercise StageAfterStepWrite.
	applyAll(t, m, entry{
		at:        t0,
		mutations: []logentry.Mutation{logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "a"}},
	})
	take()
	st, err := m.PlanColumnarStep()
	if err != nil || st == nil {
		t.Fatalf("PlanColumnarStep = %v, %v, want a rewrite step", st, err)
	}
	if err := st.Run(); err != nil {
		st.Release()
		t.Fatalf("Step.Run: %v", err)
	}
	if err := m.CommitColumnarStep(st); err != nil {
		st.Release()
		t.Fatalf("CommitColumnarStep: %v", err)
	}
	st.Release()
	got = take()
	if !slices.Contains(got, statemachine.StageAfterStepWrite) {
		t.Fatalf("CommitColumnarStep stages = %v, want %v", got, statemachine.StageAfterStepWrite)
	}

	// Close a View to exercise StageBeforeStreamReclaim.
	v := view(t, m)
	take()
	closeView(t, v)
	got = take()
	if !slices.Contains(got, statemachine.StageBeforeStreamReclaim) {
		t.Fatalf("View.Close stages = %v, want %v", got, statemachine.StageBeforeStreamReclaim)
	}
}
