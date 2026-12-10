//go:build osmiatest

package harness_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
)

type commitlogHandle struct {
	*commitlog.ShardLog
	cl *commitlog.CommitLog
}

func (h *commitlogHandle) Close() error {
	return errors.Join(h.ShardLog.Close(), h.cl.Close())
}

func openCommitLog(disk vfs.FS, dir string) (journal.Log, error) {
	cl, err := commitlog.Open(disk, filepath.Join(dir, "wal"), commitlog.Options{})
	if err != nil {
		return nil, err
	}
	sl, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		return nil, errors.Join(err, cl.Close())
	}
	return &commitlogHandle{ShardLog: sl, cl: cl}, nil
}

// walLayer is the CommitLog Journal, in the directory wal of the data
// directory. It opens the CommitLog with the zero Options, so it takes the
// segment size of the build.
var walLayer = harness.LogLayer{
	Name: "wal",
	Open: openCommitLog,
	Reopen: func(l journal.Log, disk vfs.FS, dir string) (journal.Log, error) {
		if err := l.Close(); err != nil {
			return nil, err
		}
		return openCommitLog(disk, dir)
	},
}

// thresholdScenes are the scenes of the paths that the internal sizes start.
var thresholdScenes = []string{"wal_segment_started", "stream_segment_started", "memtable_flushed", "checkpoint_written", "columnar_mempart_flushed"}

// TestSmallThresholdsReachEachPath runs the load of the fixed seeds on the
// WAL with the small thresholds of the test-only build. The run passes when
// the checkers find no violation, and when the scene of each path that a size
// starts happened: the change of a WAL segment, the change of a segment of a
// stream, the flush of a full memtable, a checkpoint, and the flush of the
// MemParts of the Columnar Store that their bytes start.
func TestSmallThresholdsReachEachPath(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	before := map[string]uint64{}
	for _, name := range thresholdScenes {
		before[name] = testport.SceneCount(name)
	}
	for _, seed := range harness.FixedSeeds() {
		res, err := harness.Run(harness.Context(t), harness.Config{Seed: seed, LogLayer: walLayer, Root: keepRoot()})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range res.Violations {
			t.Error(v)
		}
		if len(res.Violations) > 0 {
			t.Errorf("the run of the seed %s with the small thresholds found %d violations, and is kept in %s", seed, len(res.Violations), res.Kept)
		}
	}
	for _, name := range thresholdScenes {
		n := testport.SceneCount(name) - before[name]
		t.Logf("the scene %s happened %d times", name, n)
		if n == 0 {
			t.Errorf("the scene %s did not happen in the run with the small thresholds", name)
		}
	}
}
