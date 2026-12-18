package engine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
)

// mergeModelFixed returns the fixed values of the model test of the merges.
// A list holds a few KiB of keys and values, and its deletes of ranges
// remove many of them: much less than the small fixed values of the
// test-only build. So the sizes are tens and hundreds of bytes, and the
// multiplier is 2: the levels from 2 to 6 fill, the steps
// push data down, move data files, and cut new files at the target, at the
// limit of the overlap, and before a slice that is not a new file. A data
// file holds a few items, so that the inputs of a merge of level 0 leave
// holes between them. Level 0 merges at two runs, as in the fixed values.
func mergeModelFixed() base.Fixed {
	f := modelFixed()
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 2
	f.DataFileSizeTarget = 64
	f.DataBlockSizeTarget = 32
	f.BaseSize = 128
	f.LevelMultiplier = 2
	f.OverlapMax = 512
	return f
}

// mergeSeeds are the seeds of the lists of the model test of the merges,
// each of modelOps operations.
var mergeSeeds = []uint64{11, 12, 13, 14, 15, 16}

// TestTheEngineWithMergesMatchesTheModel gives lists with steps at random
// places to the engine, which runs its steps until none is left at each of
// them: flushes, merges of level 0, and push-downs. Each read of the engine
// and of its snapshots matches the model (SE-2), and after each call the
// directory holds only the manifest, the files that it names, and the files
// of the open snapshots (SE-5). The lists run twice: with the pinned
// memtables in memory, and with each pinned memtable moved to a file right
// after the switch of the flush, while the merges replace the data files
// that the snapshots hold.
func TestTheEngineWithMergesMatchesTheModel(t *testing.T) {
	for _, moving := range []bool{false, true} {
		for _, seed := range mergeSeeds {
			f := mergeModelFixed()
			if moving {
				f.PinnedMemtableMemoryMax = 0
			}
			fsys := newMoves(vfs.NewMem())
			if err := kvtest.Run(openStore(f), fsys, modelOptions(seed, modelOps)); err != nil {
				t.Fatalf("the seed %d, with moves %t: %v", seed, moving, err)
			}
			if moving && fsys.n < 3 {
				t.Fatalf("the run of the seed %d moved %d memtables, want 3 or more", seed, fsys.n)
			}
		}
	}
}
