package commitlog

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/reclaim"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const sceneSegmentStarted = "wal_segment_started"

const (
	defectCommitWithoutFsync = "commit_without_fsync"
	defectIgnoreFailedFsync  = "ignore_failed_fsync"
	defectDropsSecondShard   = "commitlog_drops_second_shard"
)

// segmentWriter runs the single group-commit writer stage and exclusively owns
// the writable tail segment file between Open and stage.Stop returning.
//
// Because segmentWriter holds no mutex and only calls downward into logstate
// and reclaim.Remover, it cannot invert lock order with checkpointer.
type segmentWriter struct {
	fsys        vfs.FS
	dir         string
	segmentSize int64
	clock       clock.Clock
	metrics     *metrics.Registry
	state       *logstate.State
	remover     *reclaim.Remover
	file        vfs.File
	stage       *background.Stage
}

func (w *segmentWriter) write() {
	for {
		switch step := w.state.NextWrite(w.segmentSize).(type) {
		case logstate.StopWrite:
			return
		case logstate.WaitWrite:
			<-step.Wake
		case logstate.RotateSegment:
			_, err := w.startSegment()
			if err != nil {
				w.state.Fail(err)
			}
			step.Reply(err)
			if err != nil {
				return
			}
		case logstate.WriteToSegment:
			if !w.commitGroup(step.Seg, step.Group) {
				return
			}
		case logstate.RotateAndWriteGroup:
			seg, err := w.startSegment()
			if err != nil {
				w.state.Fail(err)
				return
			}
			if step.Full {
				testport.Scene(sceneSegmentStarted)
			}
			if !w.commitGroup(seg, step.Group) {
				return
			}
		}
	}
}

func (w *segmentWriter) commitGroup(seg logstate.SegmentMeta, g *logstate.Group) bool {
	walformat.SealFrame(g.Buf, g.Count)
	frame := g.Buf
	count := g.Count
	if testport.Enabled && testport.Defect(defectDropsSecondShard) {
		frame, count = dropSecondShard(frame)
	}
	if err := w.writeFrame(seg, frame, count); err != nil {
		w.state.Fail(err)
		return false
	}
	if err := w.state.RecordCommitted(int64(len(frame)), g.Entries, g.EntryBytes, clock.Monotonic()); err != nil {
		w.state.Fail(err)
		return false
	}
	return true
}

func (w *segmentWriter) writeFrame(seg logstate.SegmentMeta, frame []byte, count int) error {
	if _, err := w.file.WriteAt(frame, seg.End); err != nil {
		return writeFailed(fmt.Errorf("write a frame of %d bytes at offset %d of the CommitLog segment %s: %w", len(frame), seg.End, seg.Path, err))
	}
	if testport.Enabled && testport.Defect(defectCommitWithoutFsync) {
		return nil
	}
	start := w.clock.MonoNow()
	if err := w.file.Sync(); err != nil {
		if testport.Enabled && testport.Defect(defectIgnoreFailedFsync) {
			return nil
		}
		return writeFailed(fmt.Errorf("sync the CommitLog segment %s: %w", seg.Path, err))
	}
	if w.metrics != nil {
		w.metrics.CommitLogSynced(w.clock.MonoNow().Sub(start), count)
	}
	return nil
}

func (w *segmentWriter) startSegment() (logstate.SegmentMeta, error) {
	seq, records := w.state.PrepareNewSegment()
	seg, f, err := createSegment(w.fsys, w.dir, seq, records)
	if err != nil {
		return logstate.SegmentMeta{}, err
	}
	oldFile := w.file
	w.file = f
	if err := oldFile.Close(); err != nil {
		return logstate.SegmentMeta{}, writeFailed(fmt.Errorf("close the CommitLog segment before %s: %w", seg.Path, err))
	}
	if err := w.remover.InstallSegment(seg, records); err != nil {
		return logstate.SegmentMeta{}, err
	}
	return seg, nil
}

func (w *segmentWriter) closeFile() error {
	if w.file == nil {
		return nil
	}
	f := w.file
	w.file = nil
	if err := f.Close(); err != nil {
		return fmt.Errorf("close the last CommitLog segment: %w", err)
	}
	return nil
}

func segmentPath(dir string, seq logstate.SegmentSeq) string {
	return filepath.Join(dir, segmentName(uint64(seq)))
}

func createSegment(fsys vfs.FS, dir string, seq logstate.SegmentSeq, records []logstate.ShardRecord) (logstate.SegmentMeta, vfs.File, error) {
	path := segmentPath(dir, seq)
	tmp := path + tmpSuffix
	f, err := fsys.Create(tmp)
	if err != nil {
		return logstate.SegmentMeta{}, nil, writeFailed(fmt.Errorf("create the CommitLog segment %s: %w", tmp, err))
	}
	fail := func(err error) (logstate.SegmentMeta, vfs.File, error) {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, writeFailed(fmt.Errorf("close the CommitLog segment %s: %w", tmp, cerr)))
		}
		return logstate.SegmentMeta{}, nil, err
	}
	headerRecs := make([]shardRecord, len(records))
	for i, r := range records {
		headerRecs[i] = shardRecord{
			shardNum:     uint32(r.Num),
			shardID:      r.ID,
			committed:    r.Committed,
			checkpointed: r.Checkpointed,
		}
	}
	header := encodeSegmentHeader(uint64(seq), headerRecs)
	if _, err := f.WriteAt(header, 0); err != nil {
		return fail(writeFailed(fmt.Errorf("write the header of the CommitLog segment %s: %w", tmp, err)))
	}
	if err := f.Sync(); err != nil {
		return fail(writeFailed(fmt.Errorf("sync the CommitLog segment %s: %w", tmp, err)))
	}
	if err := fsys.Rename(tmp, path); err != nil {
		return fail(writeFailed(fmt.Errorf("rename the CommitLog segment %s: %w", tmp, err)))
	}
	if err := reclaim.SyncDir(fsys, dir); err != nil {
		return fail(err)
	}
	size := int64(len(header))
	return logstate.SegmentMeta{
		Path:  path,
		Seq:   seq,
		Start: size,
		End:   size,
	}, f, nil
}
