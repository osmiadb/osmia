//go:build osmiatest

package statemachine_test

import (
	"slices"
	"sync"
	"testing"
	"time"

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

	// Entry 1 has a stream mutation, exercising StageAfterStreamMutate ->
	// StageAfterTablesWrite.
	applyAll(t, m, entry{
		at:        t0,
		mutations: []logentry.Mutation{emit(1, 0, "e0", "e1", "e2")},
	})
	got := take()
	wantApply := []statemachine.CommitStage{
		statemachine.StageAfterStreamMutate,
		statemachine.StageAfterTablesWrite,
	}
	if !slices.Equal(got, wantApply) {
		t.Fatalf("Apply stages = %v, want %v", got, wantApply)
	}

	// Entry 2 puts one catalog key, exercising StageAfterCatalogRecord ->
	// StageAfterTablesWrite.
	applyAll(t, m, entry{
		at:        t0.Add(time.Microsecond),
		mutations: []logentry.Mutation{put(descriptorKey, "d2")},
	})
	got = take()
	wantCatalogApply := []statemachine.CommitStage{
		statemachine.StageAfterCatalogRecord,
		statemachine.StageAfterTablesWrite,
	}
	if !slices.Equal(got, wantCatalogApply) {
		t.Fatalf("catalog Apply stages = %v, want %v", got, wantCatalogApply)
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
