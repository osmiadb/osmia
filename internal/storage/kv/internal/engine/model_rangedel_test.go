package engine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
)

// rewriteModelFixed returns the fixed values of the model test of the
// rewrites: the fixed values of the model test of the flushes, with limits
// of the slices that the deletes of ranges of a list pass. A data file with
// two slices passes DataFileSlicesMax, and a state with two extra slices
// passes ExtraSlicesMax, so that the steps reach each row of the rewrites:
// one extra slice reaches RowFileSlices, and two reach RowSlices. The advances
// of the clock reach the rows of the times.
func rewriteModelFixed() base.Fixed {
	f := modelFixed()
	f.DataFileSlicesMax = 1
	f.ExtraSlicesMax = 1
	return f
}

// mergeRewriteModelFixed returns the fixed values of the model test of the
// merges, with the limits of the slices of rewriteModelFixed, so that the
// rewrites run among the merges, in each level.
func mergeRewriteModelFixed() base.Fixed {
	f := mergeModelFixed()
	f.DataFileSlicesMax = 1
	f.ExtraSlicesMax = 1
	return f
}

// rewriteSeeds are the seeds of the lists of the model test of the
// rewrites, each of modelOps operations.
var rewriteSeeds = []uint64{21, 22, 23, 24, 25, 26}

// TestTheEngineWithRewritesMatchesTheModel gives lists with deletes of
// ranges, advances of the clock, and steps at random places to the engine,
// whose limits of the slices are small: the flushes narrow and split the
// slices, and the steps rewrite the data files by the four rows of the
// rewrites, with and without merges. Each read of the engine and of its
// snapshots matches the model (SE-2), and after each call the directory
// holds only the manifest, the files that it names, and the files of the
// open snapshots (SE-5).
func TestTheEngineWithRewritesMatchesTheModel(t *testing.T) {
	for _, f := range []base.Fixed{rewriteModelFixed(), mergeRewriteModelFixed()} {
		for _, seed := range rewriteSeeds {
			if err := kvtest.Run(openStore(f), vfs.NewMem(), modelOptions(seed, modelOps)); err != nil {
				t.Fatalf("the base size %d: %v", f.BaseSize, err)
			}
		}
	}
}
