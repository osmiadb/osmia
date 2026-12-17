package commitlog

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// recover reads the segments of the directory, checks them, initializes the
// shard table from segment headers, and replays frames to recover each shard's
// committed LSN, checkpointed LSN, and next LSN. It removes unfinished .tmp
// files and truncates any torn tail on the last segment. When the directory
// has no segment, it creates segment 1.
func (c *CommitLog) recover() error {
	names, err := c.fsys.List(c.dir)
	if err != nil {
		return fmt.Errorf("list the CommitLog directory: %w", err)
	}
	var seqs []uint64
	changed := false
	for _, name := range names {
		if base, ok := strings.CutSuffix(name, tmpSuffix); ok {
			if _, seg := parseSegmentName(base); seg {
				if err := c.fsys.Remove(filepath.Join(c.dir, name)); err != nil {
					return writeFailed(fmt.Errorf("remove the file %s that the CommitLog did not finish: %w", name, err))
				}
				changed = true
			}
			continue
		}
		if seq, ok := parseSegmentName(name); ok {
			// List sorts the names, and segment names are zero-padded to 20
			// digits, so seqs is in ascending sequence order.
			seqs = append(seqs, seq)
		}
	}
	if changed {
		if err := syncDir(c.fsys, c.dir); err != nil {
			return err
		}
	}

	if len(seqs) == 0 {
		seg, f, err := c.createSegment(1, nil)
		if err != nil {
			return err
		}
		c.segments = []*segment{seg}
		c.file = f
		c.nextSeq = 2
		c.nextShardNum = 1
		return nil
	}

	expectedSeq := seqs[0]
	var maxShardNum uint32
	for i, seq := range seqs {
		path := c.segmentPath(seq)
		if seq != expectedSeq {
			return corrupted(fmt.Errorf("the CommitLog segment %s has sequence number %d, expected %d", path, seq, expectedSeq))
		}
		isLast := i == len(seqs)-1
		seg, nextMax, err := c.recoverSegment(path, seq, i == 0, isLast, maxShardNum)
		if err != nil {
			return err
		}
		maxShardNum = nextMax
		c.segments = append(c.segments, seg)
		expectedSeq++
	}
	c.nextSeq = expectedSeq
	c.nextShardNum = maxShardNum + 1
	return nil
}

// recoverSegment reads, validates, and scans one segment. For the oldest
// surviving segment (isFirst == true), it initializes per-shard committed and
// checkpointed floors from the segment header shard table. For subsequent
// segments, it verifies shard table consistency against the state produced by
// prior segments. For the last segment, it truncates any torn tail and keeps
// the segment open for writing.
func (c *CommitLog) recoverSegment(path string, seq uint64, isFirst, isLast bool, maxShardNum uint32) (*segment, uint32, error) {
	data, err := vfs.ReadFile(c.fsys, path)
	if err != nil {
		return nil, 0, corrupted(fmt.Errorf("read the CommitLog segment %s: %w", path, err))
	}
	headerEnd, recs, err := decodeSegmentHeader(data, seq)
	if err != nil {
		var ev *errFormatVersion
		if errors.As(err, &ev) {
			return nil, 0, err
		}
		return nil, 0, corrupted(fmt.Errorf("check the CommitLog segment %s: %w", path, err))
	}

	if isFirst {
		for _, r := range recs {
			st := &shardState{
				num:          r.shardNum,
				id:           r.shardID,
				committed:    r.committed,
				checkpointed: r.checkpointed,
				next:         r.committed + 1,
				changed:      make(chan struct{}),
			}
			c.shardsByNum[r.shardNum] = st
			c.shardsByID[r.shardID] = st
			if r.shardNum > maxShardNum {
				maxShardNum = r.shardNum
			}
		}
	} else {
		seen := make(map[uint32]bool, len(recs))
		for _, r := range recs {
			seen[r.shardNum] = true
			if st, ok := c.shardsByNum[r.shardNum]; ok {
				if st.id != r.shardID {
					return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s assigns shard number %d to %q, expected %q", path, r.shardNum, r.shardID, st.id))
				}
				if r.committed != st.committed {
					return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s records shard %q committed LSN %d, expected %d", path, r.shardID, r.committed, st.committed))
				}
				if r.checkpointed < st.checkpointed || r.checkpointed > st.committed {
					return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s records shard %q checkpointed LSN %d outside [%d, %d]", path, r.shardID, r.checkpointed, st.checkpointed, st.committed))
				}
				st.checkpointed = r.checkpointed
			} else {
				if _, dup := c.shardsByID[r.shardID]; dup {
					return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s registers shard %q under number %d after another number", path, r.shardID, r.shardNum))
				}
				if r.committed != 0 || r.checkpointed != 0 {
					return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s introduces new shard %q with committed=%d checkpointed=%d", path, r.shardID, r.committed, r.checkpointed))
				}
				st := &shardState{
					num:     r.shardNum,
					id:      r.shardID,
					next:    1,
					changed: make(chan struct{}),
				}
				c.shardsByNum[r.shardNum] = st
				c.shardsByID[r.shardID] = st
				if r.shardNum > maxShardNum {
					maxShardNum = r.shardNum
				}
			}
		}
		for num, st := range c.shardsByNum {
			if !seen[num] {
				return nil, 0, corrupted(fmt.Errorf("the CommitLog segment %s omits shard %q (%d) from its header", path, st.id, num))
			}
		}
	}

	c.persistedShards = make(map[uint32]bool, len(recs))
	c.persistedCheckpointed = make(map[uint32]logentry.LSN, len(recs))
	for _, r := range recs {
		c.persistedShards[r.shardNum] = true
		c.persistedCheckpointed[r.shardNum] = r.checkpointed
	}

	seg := &segment{
		path:   path,
		seq:    seq,
		start:  headerEnd,
		end:    headerEnd,
		shards: make(map[uint32]shardSpan),
		reader: &segReader{},
	}
	torn := false
	off := headerEnd
	for off < int64(len(data)) {
		h, entries, err := decodeFrame(data[off:])
		if err != nil {
			if isLast && tornTail(data[off:], off) {
				torn = true
				break
			}
			return nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s: %w", off, path, err))
		}
		for _, e := range entries {
			st, ok := c.shardsByNum[e.shardNum]
			if !ok {
				return nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s references unknown shard %d", off, path, e.shardNum))
			}
			if e.lsn != st.committed+1 {
				return nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s has shard %q LSN %d, expected %d", off, path, st.id, e.lsn, st.committed+1))
			}
			st.committed = e.lsn
			st.next = e.lsn + 1
			span, has := seg.shards[e.shardNum]
			if !has {
				span.first = e.lsn
			}
			span.last = e.lsn
			seg.shards[e.shardNum] = span
			seg.hasFrames = true
		}
		off += h.size()
		seg.end = off
	}

	if !isLast {
		return seg, maxShardNum, nil
	}

	f, err := c.fsys.OpenReadWrite(path)
	if err != nil {
		return nil, 0, writeFailed(fmt.Errorf("open the last CommitLog segment %s for writing: %w", path, err))
	}
	if torn {
		err := f.Truncate(seg.end)
		if err == nil {
			err = f.Sync()
		}
		if err != nil {
			err = writeFailed(fmt.Errorf("cut the torn tail of the last CommitLog segment %s at offset %d: %w", path, seg.end, err))
			if cerr := f.Close(); cerr != nil {
				err = errors.Join(err, fmt.Errorf("close the last CommitLog segment %s: %w", path, cerr))
			}
			return nil, 0, err
		}
	}
	c.file = f
	return seg, maxShardNum, nil
}
