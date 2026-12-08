package harness

import (
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

// The faults of the Columnar Store on a server: a kill and a failed write or
// sync while a flush of the MemParts, a merge, or a rewrite writes a part, a
// changed bit of a part, and a clock that stands past the TTL of an
// Append-Only table at the start of a server. They need the test-only build.

// The scenes of background Columnar Store merge and rewrite faults.
const (
	SceneKillInColumnarMerge          = "kill_in_columnar_merge"
	SceneKillInColumnarRewrite        = "kill_in_columnar_rewrite"
	SceneStopOnColumnarMergeFailure   = "stop_on_columnar_merge_failure"
	SceneStopOnColumnarRewriteFailure = "stop_on_columnar_rewrite_failure"
)

// flipColumnar changes one bit of a part of the Columnar Store of any shard
// under shardsDir, as f picks it, and returns the change. A part is
// immutable, and its CRC-32C covers each of its bytes, so a read of the
// changed part stops with data_corrupted, with an error that names the part,
// and a read of the other parts returns their rows.
func flipColumnar(shardsDir string, f Flip) (engineChange, error) {
	var paths []string
	err := filepath.WalkDir(shardsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if strings.HasSuffix(d.Name(), ".cpart") && filepath.Base(filepath.Dir(path)) == columnarDir {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return engineChange{}, fmt.Errorf("list the parts of the columnar store: %w", err)
	}
	if len(paths) == 0 {
		return engineChange{}, fmt.Errorf("the shards in %s have no part of the columnar store", shardsDir)
	}
	slices.Sort(paths)
	r := rand.New(rand.NewPCG(f.Seed, 1))
	path := paths[r.IntN(len(paths))]
	data, err := os.ReadFile(path)
	if err != nil {
		return engineChange{}, err
	}
	c := bitChange{path: path, off: r.Int64N(int64(len(data))), bit: 1 << r.IntN(8), removable: true}
	data[c.off] ^= c.bit
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return engineChange{}, err
	}
	return engineChange{change: c, name: filepath.Base(path)}, nil
}

// planServerColumnarFlushKill returns the lives of a run of a kill of a
// server while a flush of the MemParts of the Columnar Store writes a part:
// a life with the load, with the small thresholds, whose process kills
// itself at the start of a write to the file of a part of a flush, and a
// life that reads every table.
func planServerColumnarFlushKill(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, disk: []DiskFault{{Op: DiskWrite, Step: StepColumnarFlush, After: r.IntN(6), Kill: true}}},
		{small: true},
	}
}

// planServerColumnarFlushWrite returns the lives of a run of a failed write
// or sync of the file of a part of a flush of the MemParts: a life with the
// load, which stops with write_failed, and a life that reads every table.
func planServerColumnarFlushWrite(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Step: StepColumnarFlush, After: r.IntN(6), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, 0
	}
	return []serverLife{
		{load: true, small: true, disk: []DiskFault{f}, want: events.WriteFailed("").Event()},
		{small: true},
	}
}

// planServerColumnarFlip returns the lives of a run with a changed bit of a
// part of the Columnar Store: a life with the load and the batch of
// txLoad.partRows after it, after whose stop the MemParts are in parts, a life that reads every table, with the counts,
// the sums, and the percentiles of the Append-Only tables, a life that reads
// them after the change, which either stops with data_corrupted or reads
// what the life before it read, after which the harness changes the bit
// back, and a life that reads every table.
func planServerColumnarFlip(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, partRows: true},
		{small: true},
		{small: true, columnarFlip: &Flip{Seed: r.Uint64()}, restore: true},
		{small: true},
	}
}

// planServerColumnarMergeKill returns the lives of a run that kills the server
// mid-merge on a Columnar Store part file.
func planServerColumnarMergeKill(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, compactLoad: true, disk: []DiskFault{{Op: DiskWrite, Step: StepColumnarMerge, After: r.IntN(4), Kill: true}}},
		{small: true},
	}
}

// planServerColumnarMergeWrite returns the lives of a run with a write or sync
// EIO fault while a Columnar Store merge writes a part file.
func planServerColumnarMergeWrite(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Step: StepColumnarMerge, After: r.IntN(4), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, 0
	}
	return []serverLife{
		{load: true, small: true, compactLoad: true, disk: []DiskFault{f}, want: events.WriteFailed("").Event()},
		{small: true},
	}
}

// planServerColumnarRewriteKill returns the lives of a run that kills the
// server mid-rewrite on a mixed-tenant Columnar Store part file.
func planServerColumnarRewriteKill(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, compactLoad: true, disk: []DiskFault{{Op: DiskWrite, Step: StepColumnarRewrite, After: r.IntN(4), Kill: true}}},
		{small: true},
	}
}

// planServerColumnarRewriteWrite returns the lives of a run with a write or
// sync EIO fault while a Columnar Store tombstone rewrite writes a part file.
func planServerColumnarRewriteWrite(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Step: StepColumnarRewrite, After: r.IntN(4), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, 0
	}
	return []serverLife{
		{load: true, small: true, compactLoad: true, disk: []DiskFault{f}, want: events.WriteFailed("").Event()},
		{small: true},
	}
}

// planServerTTL returns the lives of a run past the TTL of aoTable: a life
// with the load and the batch txLoad.partRows after it, and a life whose
// server starts with the clock of the operating system stopped at ttlClock.
// The load can truncate aoTable after its last append, so the batch gives
// the first day of aoDays a row in every run. The leader time of the second
// life is past the TTL of the first day of aoDays, and before that of the
// second, so its first round of the expiry commits an entry that expires the
// first day, and the life then reads every table.
func planServerTTL(Seed) []serverLife {
	return []serverLife{
		{load: true, small: true, partRows: true},
		{small: true, clockAt: ttlClock},
	}
}
