package commitlog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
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
	segOpt, firstAvail, err := c.index.FindShardRangeSegment(sh, next)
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
			segOpt2, firstAvail2, err2 := c.index.FindShardRangeSegment(sh, next)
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

// ScanDirReadOnly validates and scans every committed frame of the CommitLog
// segments in dir without creating, modifying, truncating, or removing any file
// in dir. Callers must already hold an exclusive lock on <dir>/LOCK so no
// writer mutates dir concurrently. Unfinished .tmp segments are ignored, and a
// torn tail on the final segment stops the scan without modifying the file.
// It returns each shard's last committed LSN recorded in segment headers and
// committed frames.
func ScanDirReadOnly(ctx context.Context, fsys vfs.FS, dir string, fn func([]FrameEntry) error) (map[ids.ShardID]logentry.LSN, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, fmt.Errorf("list CommitLog directory %s: %w", dir, err)
	}
	var seqs []logstate.SegmentSeq
	for _, name := range names {
		if strings.HasSuffix(name, tmpSuffix) {
			continue
		}
		if seq, ok := parseSegmentName(name); ok {
			seqs = append(seqs, logstate.SegmentSeq(seq))
		}
	}
	if len(seqs) == 0 {
		return nil, nil
	}
	rs := &recoveryState{
		fsys:        fsys,
		dir:         dir,
		shardsByNum: make(map[logstate.ShardNum]*logstate.ShardRecord),
		shardsByID:  make(map[ids.ShardID]*logstate.ShardRecord),
	}
	var maxShardNum logstate.ShardNum
	expectedSeq := seqs[0]
	for i, seq := range seqs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path := segmentPath(dir, seq)
		if seq != expectedSeq {
			return nil, corrupted(fmt.Errorf("the CommitLog segment %s has sequence number %d, expected %d", path, seq, expectedSeq))
		}
		data, err := vfs.ReadFile(fsys, path)
		if err != nil {
			return nil, corrupted(fmt.Errorf("read the CommitLog segment %s: %w", path, err))
		}
		headerEnd, recs, err := decodeSegmentHeader(data, uint64(seq))
		if err != nil {
			if _, ok := errors.AsType[*errFormatVersion](err); ok {
				return nil, err
			}
			return nil, corrupted(fmt.Errorf("check the CommitLog segment %s: %w", path, err))
		}
		if i == 0 {
			maxShardNum = rs.initShardTable(recs, maxShardNum)
		} else {
			maxShardNum, err = rs.validateShardTable(path, recs, maxShardNum)
			if err != nil {
				return nil, err
			}
		}
		isLast := i == len(seqs)-1
		off := headerEnd
		for off < int64(len(data)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			h, entries, err := walformat.DecodeFrame(data[off:])
			if err != nil {
				if isLast && tornTail(data[off:], off) {
					break
				}
				return nil, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s: %w", off, path, err))
			}
			frame := make([]FrameEntry, 0, len(entries))
			for _, e := range entries {
				st, ok := rs.shardsByNum[e.ShardNum]
				if !ok {
					return nil, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s references unknown shard %d", off, path, e.ShardNum))
				}
				if e.LSN != st.Committed+1 {
					return nil, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s has shard %q LSN %d, expected %d", off, path, st.ID, e.LSN, st.Committed+1))
				}
				st.Committed = e.LSN
				frame = append(frame, FrameEntry{
					ShardID: st.ID,
					LSN:     e.LSN,
					Data:    bytes.Clone(e.Data),
				})
			}
			if len(frame) > 0 && fn != nil {
				if err := fn(frame); err != nil {
					return nil, err
				}
			}
			off += h.Size()
		}
		expectedSeq++
	}
	committed := make(map[ids.ShardID]logentry.LSN, len(rs.shardsByID))
	for id, st := range rs.shardsByID {
		committed[id] = st.Committed
	}
	return committed, nil
}
