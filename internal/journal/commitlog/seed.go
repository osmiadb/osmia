package commitlog

import (
	"cmp"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
)

// SeedShard identifies one shard and its restored applied LSN when seeding a
// fresh CommitLog directory.
type SeedShard struct {
	ShardID    ids.ShardID
	AppliedLSN logentry.LSN
}

// Seed initializes an empty CommitLog directory (containing zero .wal files)
// by atomically writing 00000000000000000001.wal with an OSMIACLG header whose
// shard table records {Committed: s.AppliedLSN, Checkpointed: s.AppliedLSN}
// sorted by ShardID, followed by a directory sync.
func Seed(fsys vfs.FS, dir string, shards []SeedShard) (err error) {
	sorted := slices.Clone(shards)
	slices.SortFunc(sorted, func(a, b SeedShard) int {
		return cmp.Compare(a.ShardID, b.ShardID)
	})
	for i, s := range sorted {
		if s.ShardID == "" {
			return errors.New("seed the CommitLog: shard ID must not be empty")
		}
		if i > 0 && s.ShardID == sorted[i-1].ShardID {
			return fmt.Errorf("seed the CommitLog: duplicate shard ID %q", s.ShardID)
		}
	}
	if err := makeDir(fsys, dir); err != nil {
		return err
	}
	lock, err := fsys.Lock(filepath.Join(dir, lockName))
	if err != nil {
		return fmt.Errorf("lock the CommitLog directory %s to seed it: %w", dir, err)
	}
	defer func() {
		if cerr := lock.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("unlock the CommitLog directory %s: %w", dir, cerr))
		}
	}()
	names, err := fsys.List(dir)
	if err != nil {
		return fmt.Errorf("list the CommitLog directory %s to seed it: %w", dir, err)
	}
	for _, name := range names {
		if strings.HasSuffix(name, segmentSuffix) {
			return fmt.Errorf("seed the CommitLog directory %s: found existing WAL segment %s", dir, name)
		}
	}
	records := make([]logstate.ShardRecord, len(sorted))
	for i, s := range sorted {
		records[i] = logstate.ShardRecord{
			Num:          logstate.ShardNum(i + 1),
			ID:           s.ShardID,
			Committed:    s.AppliedLSN,
			Checkpointed: s.AppliedLSN,
		}
	}
	_, f, err := createSegment(fsys, dir, 1, records)
	if err != nil {
		return fmt.Errorf("seed the CommitLog directory %s: %w", dir, err)
	}
	if cerr := f.Close(); cerr != nil {
		return fmt.Errorf("close the seeded CommitLog segment in %s: %w", dir, cerr)
	}
	return nil
}
