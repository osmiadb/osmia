package commitlog

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/reclaim"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
)

type recovered struct {
	nextSeq      logstate.SegmentSeq
	nextShardNum logstate.ShardNum
	shards       []logstate.ShardRecord
	segments     []logstate.SegmentInit
	file         vfs.File
}

type recoveryState struct {
	fsys        vfs.FS
	dir         string
	shardsByNum map[logstate.ShardNum]*logstate.ShardRecord
	shardsByID  map[ids.ShardID]*logstate.ShardRecord
}

// recoverCommitLog reads the segments of the directory, checks them,
// initializes the shard table from segment headers, and replays frames to
// recover each shard's committed LSN, checkpointed LSN, and next LSN. It
// removes unfinished .tmp files and truncates any torn tail on the last
// segment. When the directory has no segment, it creates segment 1.
func recoverCommitLog(fsys vfs.FS, dir string) (recovered, error) {
	names, err := fsys.List(dir)
	if err != nil {
		return recovered{}, fmt.Errorf("list the CommitLog directory: %w", err)
	}
	var seqs []logstate.SegmentSeq
	changed := false
	for _, name := range names {
		if base, ok := strings.CutSuffix(name, tmpSuffix); ok {
			if _, seg := parseSegmentName(base); seg {
				if err := fsys.Remove(filepath.Join(dir, name)); err != nil {
					return recovered{}, writeFailed(fmt.Errorf("remove the file %s that the CommitLog did not finish: %w", name, err))
				}
				changed = true
			}
			continue
		}
		if seq, ok := parseSegmentName(name); ok {
			// List sorts the names, and segment names are zero-padded to 20
			// digits, so seqs is in ascending sequence order.
			seqs = append(seqs, logstate.SegmentSeq(seq))
		}
	}
	if changed {
		if err := reclaim.SyncDir(fsys, dir); err != nil {
			return recovered{}, err
		}
	}

	if len(seqs) == 0 {
		meta, f, err := createSegment(fsys, dir, 1, nil)
		if err != nil {
			return recovered{}, err
		}
		return recovered{
			nextSeq:      2,
			nextShardNum: 1,
			segments:     []logstate.SegmentInit{{Meta: meta, Shards: make(map[logstate.ShardNum]logstate.ShardSpan)}},
			file:         f,
		}, nil
	}

	rs := &recoveryState{
		fsys:        fsys,
		dir:         dir,
		shardsByNum: make(map[logstate.ShardNum]*logstate.ShardRecord),
		shardsByID:  make(map[ids.ShardID]*logstate.ShardRecord),
	}
	expectedSeq := seqs[0]
	var maxShardNum logstate.ShardNum
	segments := make([]logstate.SegmentInit, 0, len(seqs))
	var tailFile vfs.File
	for i, seq := range seqs {
		path := segmentPath(dir, seq)
		if seq != expectedSeq {
			return recovered{}, corrupted(fmt.Errorf("the CommitLog segment %s has sequence number %d, expected %d", path, seq, expectedSeq))
		}
		isLast := i == len(seqs)-1
		seg, f, nextMax, err := rs.recoverSegment(path, seq, i == 0, isLast, maxShardNum)
		if err != nil {
			return recovered{}, err
		}
		maxShardNum = nextMax
		segments = append(segments, seg)
		tailFile = f
		expectedSeq++
	}
	shards := make([]logstate.ShardRecord, 0, len(rs.shardsByNum))
	for _, r := range rs.shardsByNum {
		shards = append(shards, *r)
	}
	return recovered{
		nextSeq:      expectedSeq,
		nextShardNum: maxShardNum + 1,
		shards:       shards,
		segments:     segments,
		file:         tailFile,
	}, nil
}

// recoverSegment reads, validates, and scans one segment. For the oldest
// surviving segment (isFirst == true), it initializes per-shard committed and
// checkpointed floors from the segment header shard table. For subsequent
// segments, it verifies shard table consistency against the state produced by
// prior segments. For the last segment, it truncates any torn tail and keeps
// the segment open for writing.
func (rs *recoveryState) recoverSegment(path string, seq logstate.SegmentSeq, isFirst, isLast bool, maxShardNum logstate.ShardNum) (logstate.SegmentInit, vfs.File, logstate.ShardNum, error) {
	data, err := vfs.ReadFile(rs.fsys, path)
	if err != nil {
		return logstate.SegmentInit{}, nil, 0, corrupted(fmt.Errorf("read the CommitLog segment %s: %w", path, err))
	}
	headerEnd, recs, err := decodeSegmentHeader(data, uint64(seq))
	if err != nil {
		if _, ok := errors.AsType[*errFormatVersion](err); ok {
			return logstate.SegmentInit{}, nil, 0, err
		}
		return logstate.SegmentInit{}, nil, 0, corrupted(fmt.Errorf("check the CommitLog segment %s: %w", path, err))
	}

	if isFirst {
		maxShardNum = rs.initShardTable(recs, maxShardNum)
	} else {
		var err error
		maxShardNum, err = rs.validateShardTable(path, recs, maxShardNum)
		if err != nil {
			return logstate.SegmentInit{}, nil, 0, err
		}
	}

	seg := logstate.SegmentInit{
		Meta: logstate.SegmentMeta{
			Path:  path,
			Seq:   seq,
			Start: headerEnd,
			End:   headerEnd,
		},
		Shards: make(map[logstate.ShardNum]logstate.ShardSpan),
	}
	torn := false
	off := headerEnd
	for off < int64(len(data)) {
		h, entries, err := walformat.DecodeFrame(data[off:])
		if err != nil {
			if isLast && tornTail(data[off:], off) {
				torn = true
				break
			}
			return logstate.SegmentInit{}, nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s: %w", off, path, err))
		}
		for _, e := range entries {
			num := e.ShardNum
			st, ok := rs.shardsByNum[num]
			if !ok {
				return logstate.SegmentInit{}, nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s references unknown shard %d", off, path, e.ShardNum))
			}
			if e.LSN != st.Committed+1 {
				return logstate.SegmentInit{}, nil, 0, corrupted(fmt.Errorf("the frame at offset %d of the CommitLog segment %s has shard %q LSN %d, expected %d", off, path, st.ID, e.LSN, st.Committed+1))
			}
			st.Committed = e.LSN
			span, has := seg.Shards[num]
			if !has {
				span.First = e.LSN
			}
			span.Last = e.LSN
			seg.Shards[num] = span
		}
		off += h.Size()
		seg.Meta.End = off
	}

	if !isLast {
		return seg, nil, maxShardNum, nil
	}

	f, err := rs.fsys.OpenReadWrite(path)
	if err != nil {
		return logstate.SegmentInit{}, nil, 0, writeFailed(fmt.Errorf("open the last CommitLog segment %s for writing: %w", path, err))
	}
	if torn {
		failCut := func(err error) error {
			err = writeFailed(fmt.Errorf("cut the torn tail of the last CommitLog segment %s at offset %d: %w", path, seg.Meta.End, err))
			if cerr := f.Close(); cerr != nil {
				err = errors.Join(err, fmt.Errorf("close the last CommitLog segment %s: %w", path, cerr))
			}
			return err
		}
		if err := f.Truncate(seg.Meta.End); err != nil {
			return logstate.SegmentInit{}, nil, 0, failCut(err)
		}
		if err := f.Sync(); err != nil {
			return logstate.SegmentInit{}, nil, 0, failCut(err)
		}
	}
	return seg, f, maxShardNum, nil
}

func (rs *recoveryState) initShardTable(recs []shardRecord, maxShardNum logstate.ShardNum) logstate.ShardNum {
	for _, r := range recs {
		num := logstate.ShardNum(r.shardNum)
		rec := &logstate.ShardRecord{
			Num:          num,
			ID:           r.shardID,
			Committed:    r.committed,
			Checkpointed: r.checkpointed,
		}
		rs.shardsByNum[num] = rec
		rs.shardsByID[r.shardID] = rec
		maxShardNum = max(maxShardNum, num)
	}
	return maxShardNum
}

func (rs *recoveryState) validateShardTable(path string, recs []shardRecord, maxShardNum logstate.ShardNum) (logstate.ShardNum, error) {
	seen := make(map[logstate.ShardNum]bool, len(recs))
	for _, r := range recs {
		num := logstate.ShardNum(r.shardNum)
		seen[num] = true
		if st, ok := rs.shardsByNum[num]; ok {
			if st.ID != r.shardID {
				return 0, corrupted(fmt.Errorf("the CommitLog segment %s assigns shard number %d to %q, expected %q", path, num, r.shardID, st.ID))
			}
			if r.committed != st.Committed {
				return 0, corrupted(fmt.Errorf("the CommitLog segment %s records shard %q committed LSN %d, expected %d", path, r.shardID, r.committed, st.Committed))
			}
			if r.checkpointed < st.Checkpointed || r.checkpointed > st.Committed {
				return 0, corrupted(fmt.Errorf("the CommitLog segment %s records shard %q checkpointed LSN %d outside [%d, %d]", path, r.shardID, r.checkpointed, st.Checkpointed, st.Committed))
			}
			st.Checkpointed = r.checkpointed
		} else {
			if _, dup := rs.shardsByID[r.shardID]; dup {
				return 0, corrupted(fmt.Errorf("the CommitLog segment %s registers shard %q under number %d after another number", path, r.shardID, num))
			}
			if r.committed != 0 || r.checkpointed != 0 {
				return 0, corrupted(fmt.Errorf("the CommitLog segment %s introduces new shard %q with committed=%d checkpointed=%d", path, r.shardID, r.committed, r.checkpointed))
			}
			rec := &logstate.ShardRecord{
				Num: num,
				ID:  r.shardID,
			}
			rs.shardsByNum[num] = rec
			rs.shardsByID[r.shardID] = rec
			maxShardNum = max(maxShardNum, num)
		}
	}
	for _, num := range slices.Sorted(maps.Keys(rs.shardsByNum)) {
		if !seen[num] {
			st := rs.shardsByNum[num]
			return 0, corrupted(fmt.Errorf("the CommitLog segment %s omits shard %q (%d) from its header", path, st.ID, num))
		}
	}
	return maxShardNum, nil
}
