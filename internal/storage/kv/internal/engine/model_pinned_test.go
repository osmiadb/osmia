package engine_test

import (
	"path"
	"strings"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// pinnedModelFixed returns the fixed values of the model test with the limit
// of the memory of the pinned memtables.
func pinnedModelFixed(limit int64) base.Fixed {
	f := modelFixed()
	f.PinnedMemtableMemoryMax = limit
	return f
}

// moves is a vfs.FS that counts the files that a move of a pinned memtable
// renames into the temporary area.
type moves struct {
	vfstest.HookFS
	mu sync.Mutex
	n  int
}

func newMoves(base vfs.FS) *moves {
	m := &moves{}
	m.HookFS = vfstest.HookFS{Base: base, OnRename: func(base vfs.FS, oldname, newname string) error {
		if strings.Contains(path.Dir(newname), manifest.TempDir) {
			m.mu.Lock()
			m.n++
			m.mu.Unlock()
		}
		return base.Rename(oldname, newname)
	}}
	return m
}

// TestTheEngineMatchesTheModelWhileSnapshotsHoldMovedMemtables gives the
// lists of the model test to an engine whose pinned memtables move to files:
// all of them, and those above a limit of about one memtable. Each read of
// the views, which hold memtables over flushes, gives the state of its view
// (SE-2). After each call, the memory of the pinned memtables is not above
// the limit, and the temporary area holds only the files of the memtables
// that open views hold (SE-5).
func TestTheEngineMatchesTheModelWhileSnapshotsHoldMovedMemtables(t *testing.T) {
	for _, limit := range []int64{0, 8 << 10} {
		for _, seed := range modelSeeds {
			fsys := newMoves(vfs.NewMem())
			if err := kvtest.Run(openStore(pinnedModelFixed(limit)), fsys, modelOptions(seed, modelOps)); err != nil {
				t.Fatalf("the limit %d, the seed %d: %v", limit, seed, err)
			}
			// The check is not vacuous: views held memtables over flushes,
			// and the memtables moved.
			if fsys.n < 3 {
				t.Fatalf("the run of the seed %d with the limit %d moved %d memtables, want 3 or more", seed, limit, fsys.n)
			}
			t.Logf("the run of the seed %d with the limit %d moved %d memtables", seed, limit, fsys.n)
		}
	}
}
