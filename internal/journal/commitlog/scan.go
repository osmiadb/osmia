package commitlog

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
)

func rangeReclaimed(shardID ids.ShardID, requested, available logentry.LSN) error {
	return fmt.Errorf("scan shard %q: %w", shardID, &journal.ErrRangeReclaimed{
		Requested: requested,
		Available: available,
	})
}

// ScanShardRange streams committed entries of shardID in the half-open range
// (afterLSN, upToLSN] in LSN order with CRC-32C verification on every frame.
// It returns *journal.ErrRangeReclaimed (wrapped with shard context) if any
// LSN in the requested range was already reclaimed.
func (c *CommitLog) ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sh, err := c.state.ShardScanRangeTarget(shardID, afterLSN, upToLSN)
	if err != nil || sh == nil {
		return err
	}
	var cur cursor
	for next := afterLSN + 1; next <= upToLSN; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.state.IsClosed() {
			return journal.ErrClosed
		}
		entries, err := c.readShardRange(sh, &cur, next)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if e.lsn > upToLSN {
				return nil
			}
			if err := fn(e.lsn, e.data); err != nil {
				return err
			}
			next = e.lsn + 1
		}
	}
	return nil
}

func (c *CommitLog) readShardRange(sh *logstate.Shard, cur *cursor, next logentry.LSN) ([]readEntry, error) {
	segOpt, firstAvail, _, err := c.index.FindShardRangeSegment(sh, next)
	if err != nil {
		return nil, err
	}
	seg, ok := segOpt.Get()
	if !ok {
		return nil, rangeReclaimed(sh.ID(), next, firstAvail)
	}
	if cur.path != seg.Path {
		*cur = cursor{path: seg.Path, off: seg.Start}
	}
	out, err := readShardFrames(c.index, cur, sh.Num(), next, seg)
	if err != nil {
		if errors.Is(err, journal.ErrClosed) {
			return nil, err
		}
		if errors.Is(err, fs.ErrNotExist) {
			segOpt2, firstAvail2, _, err2 := c.index.FindShardRangeSegment(sh, next)
			if errors.Is(err2, journal.ErrClosed) {
				return nil, err2
			}
			if err2 == nil {
				if seg2, ok2 := segOpt2.Get(); !ok2 || seg2.Seq != seg.Seq {
					return nil, rangeReclaimed(sh.ID(), next, firstAvail2)
				}
			}
		}
		return nil, err
	}
	return out, nil
}
