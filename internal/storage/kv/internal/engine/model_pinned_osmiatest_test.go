//go:build osmiatest

package engine_test

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestTheEngineWithMovedMemtablesMatchesTheModelAfterAStop records lists on
// an engine whose pinned memtables all move to files, and stops the disk at
// each boundary of each recording. Each list moves memtables, so the
// recordings hold the writes of their files. The engine that opens after
// each stop holds the batches that the last durable step made durable
// (SE-1), and its directory holds only the manifest, the files that it
// names, the lock file, and an empty temporary area, or none (SE-5).
func TestTheEngineWithMovedMemtablesMatchesTheModelAfterAStop(t *testing.T) {
	for _, seed := range stopSeeds[:3] {
		fsys := &moves{FS: vfs.NewMem()}
		if err := kvtest.Run(openStore(pinnedModelFixed(0)), fsys, modelOptions(seed, stopOps)); err != nil {
			t.Fatal(err)
		}
		if fsys.n == 0 {
			t.Fatalf("the list of the seed %d moved no memtable", seed)
		}
		r, err := kvtest.Record(openStore(pinnedModelFixed(0)), modelOptions(seed, stopOps))
		if err != nil {
			t.Fatal(err)
		}
		if err := testworkers.Each(r.Boundaries(), r.CheckStop); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTwoRunsWithMovedMemtablesMakeTheSameDisk runs each list twice on an
// engine whose pinned memtables all move to files, and compares the
// operations of the disk. The files of the moved memtables have the same
// names and the same bytes in both runs, as the data files do (SE-9).
func TestTwoRunsWithMovedMemtablesMakeTheSameDisk(t *testing.T) {
	for _, seed := range modelSeeds[:3] {
		o := modelOptions(seed, modelOps)
		a, err := record(pinnedModelFixed(0), o)
		if err != nil {
			t.Fatal(err)
		}
		b, err := record(pinnedModelFixed(0), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := sameOps(a, b); err != nil {
			t.Fatalf("the seed %d: %v", seed, err)
		}
	}
}

// TestTheModelTestFindsAnEngineThatKeepsItsPinnedMemtablesInMemory gives a
// list to an engine that moves no pinned memtable. The check after a call
// finds their memory above the limit.
func TestTheModelTestFindsAnEngineThatKeepsItsPinnedMemtablesInMemory(t *testing.T) {
	engine.SetNoMove(t)
	err := kvtest.Run(openStore(pinnedModelFixed(0)), vfs.NewMem(), modelOptions(modelSeeds[0], modelOps))
	if err == nil || !strings.Contains(err.Error(), "above the limit") {
		t.Fatalf("the model test of the engine with the defect returned %v, want the memory above the limit", err)
	}
}
