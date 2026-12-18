package engine_test

import (
	"path"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// valueModelFixed returns the fixed values of the model test of the value
// files: the fixed values of the model test of the rewrites, with a large
// value of 6 bytes or more. That is around the values of the lists: a value
// names its batch and its write, so "b9w0" has 4 bytes, "b10w0" 5, and
// "b100w0" 6, and one value in sixteen has a few hundred bytes. A step
// splits a group whose large values reach 24 bytes, so a step of a few large
// values of a group splits it, and a step of one or two does not. A value
// file ends at 48 bytes, so a step writes several, and a value has chunks of
// 4 bytes. With merges, the merges copy the references among the levels.
func valueModelFixed(merges bool) base.Fixed {
	f := rewriteModelFixed()
	if merges {
		f = mergeRewriteModelFixed()
	}
	f.LargeValueThreshold = 5
	f.ValueSplitMin = 12
	f.ValueFileSizeTarget = 32
	f.ValueChunkSize = 4
	return f
}

// valueSeeds are the seeds of the lists of the model test of the value
// files, each of modelOps operations.
var valueSeeds = []uint64{31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42}

// valueWrites is a vfs.FS that counts the value files that the engine
// renames to their names.
type valueWrites struct {
	vfstest.HookFS
	mu sync.Mutex
	n  int
}

func newValueWrites(fsys vfs.FS) *valueWrites {
	w := &valueWrites{}
	w.HookFS = vfstest.HookFS{Base: fsys, OnRename: func(fsys vfs.FS, oldname, newname string) error {
		if f, ok := base.ParseFileName(path.Base(newname)); ok && f.Kind() == base.ValueFile {
			w.mu.Lock()
			w.n++
			w.mu.Unlock()
		}
		return fsys.Rename(oldname, newname)
	}}
	return w
}

// TestTheEngineWithValueFilesMatchesTheModel gives lists with values around
// the threshold of a large value, in five groups, with deletes of ranges,
// advances of the clock, and steps, to the engine: the steps write value
// files, copy the references, and rewrite the value files. Each read of the
// engine and of its snapshots matches the model (SE-2), and after each call
// the directory holds only the manifest, the files that it names, and the
// files of the open snapshots (SE-5).
func TestTheEngineWithValueFilesMatchesTheModel(t *testing.T) {
	for _, merges := range []bool{false, true} {
		total := 0
		for _, seed := range valueSeeds {
			fsys := newValueWrites(vfs.NewMem())
			if err := kvtest.Run(openStore(valueModelFixed(merges)), fsys, modelOptions(seed, modelOps)); err != nil {
				t.Fatalf("the seed %d, with merges %t: %v", seed, merges, err)
			}
			total += fsys.n
		}
		// The check is not vacuous: the steps wrote value files.
		if total < 20 {
			t.Fatalf("the runs with merges %t wrote %d value files, want 20 or more", merges, total)
		}
		t.Logf("the runs with merges %t wrote %d value files", merges, total)
	}
}
